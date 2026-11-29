//! rustup source
//!
//! Rustup source provides a file list of recent rustup toolchains.
//! It is recommended to use it with `--no-delete` flag. This source
//! yields path snapshots.

use crate::common::{Mission, SnapshotConfig, SnapshotPath, TransferURL};
use crate::error::{Error, Result};
use crate::traits::{SnapshotStorage, SourceStorage};
use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use futures_util::{StreamExt, TryStreamExt, stream};
use regex::Regex;
use reqwest::StatusCode;
use slog::{info, warn};
use structopt::StructOpt;

#[derive(Debug, StructOpt)]
pub struct Rustup {
    #[structopt(long, default_value = "https://static.rust-lang.org")]
    pub base: String,
    #[structopt(long, default_value = "120")]
    pub days_to_retain: usize,
}

fn day_earlier(date_time: DateTime<Utc>, days: i64) -> Option<DateTime<Utc>> {
    date_time.checked_sub_signed(Duration::days(days))
}

#[async_trait]
impl SnapshotStorage<SnapshotPath> for Rustup {
    async fn snapshot(
        &mut self,
        mission: Mission,
        config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotPath>> {
        let logger = mission.logger;
        let progress = mission.progress;
        let client = mission.client;

        let channels = ["beta", "stable", "nightly"];

        info!(logger, "fetching channels...");

        let matcher = Regex::new(r#"url = "(.*)""#).unwrap();

        let now = Utc::now();
        let mut targets = vec![];
        for day_back in 0..self.days_to_retain {
            let day = day_earlier(now, day_back as i64).unwrap();
            let day_string = day.format("%Y-%m-%d");
            for channel in &channels {
                targets.push((day_string.to_string(), channel.to_string()));
            }
        }

        // cache 4x more stable toolchains
        for day_back in self.days_to_retain..self.days_to_retain * 4 {
            let day = day_earlier(now, day_back as i64).unwrap();
            let day_string = day.format("%Y-%m-%d");
            targets.push((day_string.to_string(), "stable".to_string()));
        }

        let packages: Result<Vec<Vec<SnapshotPath>>> =
            stream::iter(targets.into_iter().map(|(day_string, channel)| {
                let client = client.clone();
                let base = self.base.clone();
                let progress = progress.clone();
                let matcher = matcher.clone();
                let logger = logger.clone();
                async move {
                    let mut caps = vec![];
                    let target = format!("dist/{}/channel-rust-{}.toml", day_string, channel);
                    progress.set_message(&target);
                    let resp = match client.get(format!("{}/{}", base, target)).send().await {
                        Ok(resp) => resp,
                        Err(err) => {
                            warn!(logger, "failed to fetch index {}: {:?}", target, err);
                            return Err(err.into());
                        }
                    };
                    let status = resp.status();
                    if matches!(status, StatusCode::NOT_FOUND | StatusCode::GONE) {
                        progress.inc(1);
                        return Ok(vec![]);
                    }
                    if !status.is_success() {
                        let err = Error::HTTPError(status);
                        warn!(logger, "failed to fetch index {}: {:?}", target, err);
                        return Err(err);
                    }
                    let data = match resp.text().await {
                        Ok(data) => data,
                        Err(err) => {
                            warn!(logger, "failed to read index {}: {:?}", target, err);
                            return Err(err.into());
                        }
                    };

                    for capture in matcher.captures_iter(&data) {
                        let url = &capture[1];
                        let url = url.replace("https://static.rust-lang.org/", "");
                        caps.push(SnapshotPath::new(url));
                    }

                    caps.push(SnapshotPath::force(target));
                    progress.inc(1);
                    Ok::<_, Error>(caps)
                }
            }))
            .buffer_unordered(config.concurrent_resolve)
            .try_collect()
            .await;

        let mut snapshot: Vec<SnapshotPath> = packages?.into_iter().flatten().collect();

        for channel in channels {
            snapshot.push(SnapshotPath::force(format!(
                "dist/channel-rust-{}.toml",
                channel
            )));
            snapshot.push(SnapshotPath::force(format!(
                "dist/channel-rust-{}.toml.sha256",
                channel
            )));
        }

        progress.finish_with_message("done");

        Ok(snapshot)
    }

    fn info(&self) -> String {
        format!("rustup, {:?}", self)
    }
}

#[async_trait]
impl SourceStorage<SnapshotPath, TransferURL> for Rustup {
    async fn get_object(&self, snapshot: &SnapshotPath, _mission: &Mission) -> Result<TransferURL> {
        Ok(TransferURL(format!("{}/{}", self.base, snapshot.0)))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use indicatif::ProgressBar;
    use reqwest::Client;
    use slog::{Discard, Logger, o};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;

    use super::*;

    const SAMPLE_MANIFEST: &str = r#"
manifest-version = "2"
date = "2026-11-26"

[pkg.cargo.target.x86_64-unknown-linux-gnu]
available = true
url = "https://static.rust-lang.org/dist/2026-11-26/cargo-nightly-x86_64-unknown-linux-gnu.tar.gz"
xz_url = "https://static.rust-lang.org/dist/2026-11-26/cargo-nightly-x86_64-unknown-linux-gnu.tar.xz"
"#;

    const S3_404_XML: &str =
        r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code></Error>"#;

    async fn spawn_rustup_server(
        overrides: HashMap<String, (u16, &'static str)>,
        expected_requests: usize,
    ) -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let overrides = Arc::new(overrides);
        let server = tokio::spawn(async move {
            for _ in 0..expected_requests {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0; 2048];
                while !request.ends_with(b"\r\n\r\n") {
                    let read = socket.read(&mut buffer).await.unwrap();
                    if read == 0 {
                        break;
                    }
                    request.extend_from_slice(&buffer[..read]);
                }
                let request = String::from_utf8_lossy(&request);
                let path = request
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap_or("");
                let (status, body) = overrides.get(path).copied().unwrap_or((404, S3_404_XML));
                let resp = format!(
                    "HTTP/1.1 {status} Fixture\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(resp.as_bytes()).await;
            }
        });
        (format!("http://{address}"), server)
    }

    fn test_mission() -> Mission {
        crate::install_crypto_provider();
        Mission {
            progress: ProgressBar::hidden(),
            client: Client::new(),
            logger: Logger::root(Discard, o!()),
        }
    }

    #[tokio::test]
    async fn snapshot_skips_404_channel_manifests_and_keeps_existing_ones() {
        let today = Utc::now().format("%Y-%m-%d").to_string();
        let existing = format!("/dist/{today}/channel-rust-nightly.toml");
        let missing_stable = format!("dist/{today}/channel-rust-stable.toml");
        let missing_beta = format!("dist/{today}/channel-rust-beta.toml");

        let mut overrides = HashMap::new();
        overrides.insert(existing, (200, SAMPLE_MANIFEST));
        // days_to_retain = 1 probes: day 0 (beta, stable, nightly) + days 1..4 (stable) = 6 requests.
        let (base, server) = spawn_rustup_server(overrides, 6).await;

        let mut rustup = Rustup {
            base,
            days_to_retain: 1,
        };
        let items = rustup
            .snapshot(
                test_mission(),
                &SnapshotConfig {
                    concurrent_resolve: 1,
                },
            )
            .await
            .unwrap();
        server.await.unwrap();

        let keys: Vec<&str> = items.iter().map(|p| p.0.as_str()).collect();
        assert!(keys.contains(&format!("dist/{today}/channel-rust-nightly.toml").as_str()));
        assert!(keys.contains(&"dist/2026-11-26/cargo-nightly-x86_64-unknown-linux-gnu.tar.gz"));
        assert!(keys.contains(&"dist/2026-11-26/cargo-nightly-x86_64-unknown-linux-gnu.tar.xz"));
        assert!(keys.contains(&"dist/channel-rust-stable.toml"));
        assert!(keys.contains(&"dist/channel-rust-stable.toml.sha256"));
        assert!(!keys.contains(&missing_stable.as_str()));
        assert!(!keys.contains(&missing_beta.as_str()));
    }

    #[tokio::test]
    async fn snapshot_fails_on_non_404_upstream_error() {
        let today = Utc::now().format("%Y-%m-%d").to_string();
        let failing = format!("/dist/{today}/channel-rust-beta.toml");

        let mut overrides = HashMap::new();
        overrides.insert(failing, (503, "Service Unavailable"));
        let (base, server) = spawn_rustup_server(overrides, 1).await;

        let mut rustup = Rustup {
            base,
            days_to_retain: 1,
        };
        let err = rustup
            .snapshot(
                test_mission(),
                &SnapshotConfig {
                    concurrent_resolve: 1,
                },
            )
            .await
            .expect_err("503 during rustup snapshot should abort before deletions");
        server.abort();

        assert!(
            matches!(err, Error::HTTPError(StatusCode::SERVICE_UNAVAILABLE)),
            "unexpected error: {err:?}"
        );
    }
}
