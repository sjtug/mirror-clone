//! Homebrew source
//!
//! Homebrew source will use brew.sh API to fetch all available bottles.
//! It will generate a list of URLs.
//!
//! Reference: <https://github.com/ustclug/ustcmirror-images/blob/master/homebrew-bottles/bottles-json/src/main.rs>
//! MIT License, Copyright (c) 2017 Jian Zeng

use crate::common::{Mission, SnapshotConfig, TransferURL};
use crate::error::{Error, Result};
use crate::timeout::{TryTimeoutExt, TryTimeoutFutureExt};
use crate::traits::{SnapshotStorage, SourceStorage};

use std::collections::{BTreeMap, HashMap};
use std::io::Read;
use std::time::Duration;

use crate::metadata::SnapshotMeta;
use async_trait::async_trait;
use flate2::read::GzDecoder;
use serde::Deserialize;
use slog::{info, warn};
use structopt::StructOpt;

const API_SEND_TIMEOUT: Duration = Duration::from_secs(60);
const API_BODY_TIMEOUT: Duration = Duration::from_secs(180);
const API_MAX_ATTEMPTS: usize = 3;
const API_RETRY_BASE: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, StructOpt)]
pub struct HomebrewConfig {
    #[structopt(long, default_value = "https://formulae.brew.sh/api/formula.json")]
    pub api_base: String,
    #[structopt(long, default_value = "all")]
    pub arch: String,
}

pub struct Homebrew {
    pub config: HomebrewConfig,
    url_mapping: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct Versions {
    stable: Option<String>,
    bottle: bool,
}

#[derive(Deserialize)]
struct Bottle {
    stable: Option<BottleStable>,
}

#[derive(Deserialize)]
struct BottleStable {
    rebuild: u64,
    files: HashMap<String, BottleInfo>,
}

#[derive(Deserialize)]
struct Formula {
    name: String,
    versions: Versions,
    bottle: Bottle,
    revision: u64,
}

#[derive(Deserialize)]
struct Formulae(Vec<Formula>);

#[derive(Deserialize)]
struct BottleInfo {
    url: String,
    #[allow(dead_code)]
    sha256: String,
}

impl Homebrew {
    pub fn new(config: HomebrewConfig) -> Self {
        Self {
            config,
            url_mapping: BTreeMap::new(),
        }
    }
}

fn decode_maybe_gzip(bytes: &[u8]) -> Result<Vec<u8>> {
    if bytes.len() >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b {
        let mut decoder = GzDecoder::new(bytes);
        let mut decoded = Vec::new();
        decoder.read_to_end(&mut decoded)?;
        Ok(decoded)
    } else {
        Ok(bytes.to_vec())
    }
}

fn is_retryable_status(status: reqwest::StatusCode) -> bool {
    status.is_server_error()
        || status == reqwest::StatusCode::TOO_MANY_REQUESTS
        || status == reqwest::StatusCode::REQUEST_TIMEOUT
}

fn retry_delay(base: Duration, attempt: usize) -> Duration {
    base * (1u32 << attempt.saturating_sub(1).min(10))
}

async fn fetch_api_json(
    client: &reqwest::Client,
    url: &str,
    logger: &slog::Logger,
) -> Result<Vec<u8>> {
    fetch_api_json_with_policy(
        client,
        url,
        logger,
        API_SEND_TIMEOUT,
        API_BODY_TIMEOUT,
        API_MAX_ATTEMPTS,
        API_RETRY_BASE,
    )
    .await
}

async fn fetch_api_json_with_policy(
    client: &reqwest::Client,
    url: &str,
    logger: &slog::Logger,
    send_timeout: Duration,
    body_timeout: Duration,
    max_attempts: usize,
    retry_base: Duration,
) -> Result<Vec<u8>> {
    let max_attempts = max_attempts.max(1);
    for attempt in 1..=max_attempts {
        let resp = match client
            .get(url)
            .header(reqwest::header::ACCEPT_ENCODING, "gzip")
            .send()
            .timeout(send_timeout)
            .await
            .into_result()
        {
            Ok(resp) => resp,
            Err(err) if attempt < max_attempts => {
                let delay = retry_delay(retry_base, attempt);
                warn!(
                    logger,
                    "transient error requesting homebrew API {} (attempt {}/{}): {}; retrying in {:?}",
                    url,
                    attempt,
                    max_attempts,
                    err,
                    delay
                );
                tokio::time::sleep(delay).await;
                continue;
            }
            Err(err) => return Err(err),
        };

        let status = resp.status();
        if !status.is_success() {
            if is_retryable_status(status) && attempt < max_attempts {
                let delay = retry_delay(retry_base, attempt);
                warn!(
                    logger,
                    "transient HTTP {} fetching homebrew API {} (attempt {}/{}); retrying in {:?}",
                    status,
                    url,
                    attempt,
                    max_attempts,
                    delay
                );
                tokio::time::sleep(delay).await;
                continue;
            }
            return Err(Error::HTTPError(status));
        }

        let bytes = match resp.bytes().timeout(body_timeout).await.into_result() {
            Ok(bytes) => bytes,
            Err(err) if attempt < max_attempts => {
                let delay = retry_delay(retry_base, attempt);
                warn!(
                    logger,
                    "transient body read error fetching homebrew API {} (attempt {}/{}): {}; retrying in {:?}",
                    url,
                    attempt,
                    max_attempts,
                    err,
                    delay
                );
                tokio::time::sleep(delay).await;
                continue;
            }
            Err(err) => return Err(err),
        };

        match decode_maybe_gzip(&bytes) {
            Ok(decoded) => return Ok(decoded),
            Err(err) if attempt < max_attempts => {
                let delay = retry_delay(retry_base, attempt);
                warn!(
                    logger,
                    "failed decoding homebrew API body from {} (attempt {}/{}): {}; retrying in {:?}",
                    url,
                    attempt,
                    max_attempts,
                    err,
                    delay
                );
                tokio::time::sleep(delay).await;
            }
            Err(err) => return Err(err),
        }
    }
    unreachable!("homebrew API retry loop always returns on final attempt")
}

#[async_trait]
impl SnapshotStorage<SnapshotMeta> for Homebrew {
    async fn snapshot(
        &mut self,
        mission: Mission,
        _config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotMeta>> {
        let logger = mission.logger;
        let progress = mission.progress;
        let client = mission.client;
        let gen_map = crate::utils::generate_s3_url_reverse_encode_map();

        info!(logger, "fetching API json...");
        progress.set_message("fetching API json...");
        let data = fetch_api_json(&client, &self.config.api_base, &logger).await?;

        info!(logger, "parsing...");
        let formulae: Formulae = serde_json::from_slice(&data)?;
        let mut snapshots = vec![];
        for f in formulae.0 {
            progress.set_message(&f.name);

            if f.versions.bottle
                && let Some(versions_stable) = f.versions.stable
                && let Some(bs) = f.bottle.stable
            {
                for (platform, v) in bs.files {
                    if self.config.arch.is_empty()
                        || self.config.arch == "all"
                        || platform == self.config.arch
                    {
                        let key = format!(
                            "{name}-{version}{revision}.{platform}.bottle{rebuild}.tar.gz",
                            name = f.name,
                            version = versions_stable,
                            revision = if f.revision == 0 {
                                "".to_owned()
                            } else {
                                format!("_{}", f.revision)
                            },
                            platform = platform,
                            rebuild = if bs.rebuild == 0 {
                                "".to_owned()
                            } else {
                                format!(".{}", bs.rebuild)
                            },
                        );
                        let key = crate::utils::rewrite_url_string(&gen_map, &key);
                        self.url_mapping.insert(key.clone(), v.url);
                        snapshots.push(SnapshotMeta {
                            key,
                            checksum_method: Some(String::from("sha256")),
                            checksum: Some(v.sha256),
                            ..Default::default()
                        });
                    }
                }
            }
        }

        progress.finish_with_message("done");

        Ok(snapshots)
    }

    fn info(&self) -> String {
        format!("homebrew, {:?}", self.config)
    }
}

#[async_trait]
impl SourceStorage<SnapshotMeta, TransferURL> for Homebrew {
    async fn get_object(&self, snapshot: &SnapshotMeta, mission: &Mission) -> Result<TransferURL> {
        let url = self
            .url_mapping
            .get(&snapshot.key)
            .expect("no URL for bottle");
        let resp = mission
            .client
            .get(url)
            .header(reqwest::header::AUTHORIZATION, "Bearer QQ==")
            .header(
                reqwest::header::ACCEPT,
                "application/vnd.oci.image.index.v1+json",
            )
            // We only need the final signed URL. Restrict the redirected request
            // to one byte and consume it so the shared HTTP/2 connection remains
            // reusable instead of resetting an abandoned full-body stream.
            .header(reqwest::header::RANGE, "bytes=0-0")
            .send()
            .timeout(Duration::from_secs(60))
            .await
            .into_result()?;
        if resp.status() != reqwest::StatusCode::PARTIAL_CONTENT {
            return Err(Error::HTTPError(resp.status()));
        }
        let resolved_url = resp.url().as_str().to_string();
        let body = resp
            .bytes()
            .timeout(Duration::from_secs(60))
            .await
            .into_result()?;
        if body.len() != 1 {
            return Err(Error::PipeError(format!(
                "homebrew redirect probe returned {} bytes instead of one",
                body.len()
            )));
        }
        Ok(TransferURL(resolved_url))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use indicatif::ProgressBar;
    use slog::{Discard, Logger, o};
    use std::io::Write;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn test_client() -> reqwest::Client {
        reqwest::Client::builder().no_proxy().build().unwrap()
    }

    fn test_logger() -> Logger {
        Logger::root(Discard, o!())
    }

    fn gzip_bytes(data: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(data).unwrap();
        encoder.finish().unwrap()
    }

    async fn read_http_request(socket: &mut tokio::net::TcpStream) -> String {
        let mut request = Vec::new();
        let mut buffer = [0; 1024];
        while !request.ends_with(b"\r\n\r\n") {
            let read = socket.read(&mut buffer).await.unwrap();
            assert!(read > 0);
            request.extend_from_slice(&buffer[..read]);
        }
        String::from_utf8(request).unwrap().to_ascii_lowercase()
    }

    #[tokio::test]
    async fn redirect_probe_requests_and_consumes_one_byte() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let final_url = format!("http://{address}/blob");
        let server = tokio::spawn(async move {
            for redirect in [Some(final_url), None] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0; 1024];
                while !request.ends_with(b"\r\n\r\n") {
                    let read = socket.read(&mut buffer).await.unwrap();
                    assert!(read > 0);
                    request.extend_from_slice(&buffer[..read]);
                }
                let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
                assert!(request.contains("\r\nrange: bytes=0-0\r\n"));

                if let Some(location) = redirect {
                    socket
                        .write_all(
                            format!(
                                "HTTP/1.1 307 Temporary Redirect\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            )
                            .as_bytes(),
                        )
                        .await
                        .unwrap();
                } else {
                    socket
                        .write_all(
                            b"HTTP/1.1 206 Partial Content\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx",
                        )
                        .await
                        .unwrap();
                }
            }
        });

        let key = "test.bottle.tar.gz".to_string();
        let mut homebrew = Homebrew::new(HomebrewConfig {
            api_base: String::new(),
            arch: "all".to_string(),
        });
        homebrew
            .url_mapping
            .insert(key.clone(), format!("http://{address}/redirect"));
        let mission = Mission {
            progress: ProgressBar::hidden(),
            client: reqwest::Client::new(),
            logger: Logger::root(Discard, o!()),
        };

        let transfer_url = homebrew
            .get_object(&SnapshotMeta::new(key), &mission)
            .await
            .unwrap();
        assert_eq!(transfer_url.0, format!("http://{address}/blob"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn snapshot_fetches_and_decodes_gzip_api_json() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let payload = br#"[{
            "name": "a2ps",
            "versions": { "stable": "4.15.8", "bottle": true },
            "revision": 0,
            "bottle": {
                "stable": {
                    "rebuild": 0,
                    "files": {
                        "arm64_sequoia": {
                            "url": "https://ghcr.io/v2/homebrew/core/a2ps/blobs/sha256:deadbeef",
                            "sha256": "deadbeef"
                        }
                    }
                }
            }
        }]"#;
        let compressed = gzip_bytes(payload);

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut socket).await;
            assert!(
                request.contains("\r\naccept-encoding: gzip\r\n"),
                "expected Accept-Encoding: gzip header in request: {request}"
            );
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                compressed.len()
            );
            socket.write_all(header.as_bytes()).await.unwrap();
            socket.write_all(&compressed).await.unwrap();
        });

        let mut homebrew = Homebrew::new(HomebrewConfig {
            api_base: format!("http://{address}/api/formula.json"),
            arch: "all".to_string(),
        });
        let mission = Mission {
            progress: ProgressBar::hidden(),
            client: test_client(),
            logger: test_logger(),
        };

        let snapshots = homebrew
            .snapshot(
                mission,
                &SnapshotConfig {
                    concurrent_resolve: 1,
                },
            )
            .await
            .unwrap();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].key, "a2ps-4.15.8.arm64_sequoia.bottle.tar.gz");
        assert_eq!(snapshots[0].checksum.as_deref(), Some("deadbeef"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn fetch_api_json_retries_after_server_error_and_body_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let server_attempts = Arc::clone(&attempts);

        let server = tokio::spawn(async move {
            // Attempt 1: 503 Service Unavailable
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut socket).await;
            server_attempts.fetch_add(1, Ordering::SeqCst);
            socket
                .write_all(
                    b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();

            // Attempt 2: send headers then stall body past body_timeout
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut socket).await;
            server_attempts.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                tokio::time::sleep(Duration::from_millis(400)).await;
            });

            // Attempt 3: uncompressed JSON body succeeds
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut socket).await;
            server_attempts.fetch_add(1, Ordering::SeqCst);
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]",
                )
                .await
                .unwrap();
        });

        let data = fetch_api_json_with_policy(
            &test_client(),
            &format!("http://{address}/api/formula.json"),
            &test_logger(),
            Duration::from_secs(2),
            Duration::from_millis(80),
            3,
            Duration::from_millis(10),
        )
        .await
        .unwrap();

        assert_eq!(data, b"[]");
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn fetch_api_json_fails_fast_on_client_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let server_attempts = Arc::clone(&attempts);

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut socket).await;
            server_attempts.fetch_add(1, Ordering::SeqCst);
            socket
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        });

        let err = fetch_api_json_with_policy(
            &test_client(),
            &format!("http://{address}/api/formula.json"),
            &test_logger(),
            Duration::from_secs(2),
            Duration::from_secs(2),
            3,
            Duration::from_millis(10),
        )
        .await
        .unwrap_err();

        assert!(matches!(
            err,
            Error::HTTPError(reqwest::StatusCode::NOT_FOUND)
        ));
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn snapshot_returns_json_error_on_malformed_body() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut socket).await;
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 8\r\nConnection: close\r\n\r\nnot-json",
                )
                .await
                .unwrap();
        });

        let mut homebrew = Homebrew::new(HomebrewConfig {
            api_base: format!("http://{address}/api/formula.json"),
            arch: "all".to_string(),
        });
        let mission = Mission {
            progress: ProgressBar::hidden(),
            client: test_client(),
            logger: test_logger(),
        };

        let err = homebrew
            .snapshot(
                mission,
                &SnapshotConfig {
                    concurrent_resolve: 1,
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, Error::JsonDecodeError(_)));
        server.await.unwrap();
    }
}
