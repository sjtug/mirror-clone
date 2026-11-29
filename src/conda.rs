//! Conda source
//!
//! Conda is a source storage that scans an conda repository.
//! This source yields a snapshot with size and checksum metadata.
//! To ensure consistency, repository data is always transferred
//! at the end. This is done by setting priority in snapshot metadata.

use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::time::Duration;
// use std::io::ErrorKind;

use async_trait::async_trait;
use futures_util::{StreamExt, TryStreamExt, stream};
use serde::Deserialize;
use serde::de::DeserializeSeed;
use slog::{info, warn};
use structopt::StructOpt;
use tokio_util::io::{StreamReader, SyncIoBridge};

use crate::common::{Mission, SnapshotConfig, TransferURL};
use crate::error::{Error, Result};
use crate::metadata::SnapshotMeta;
use crate::traits::{SnapshotStorage, SourceStorage};

#[derive(Debug, Clone, StructOpt)]
pub struct CondaConfig {
    pub repo_config: String,
}

#[derive(Deserialize)]
pub struct CondaRepos {
    pub base: String,
    pub repos: Vec<String>,
    #[serde(default)]
    pub exclude: Vec<String>,
}

pub struct Conda {
    /// conda config path
    config: CondaConfig,
    /// parsed conda repos
    repos: CondaRepos,
}

mod de {
    use std::fmt::Formatter;

    use serde::Deserializer;
    use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, Visitor};

    use crate::metadata::SnapshotMeta;

    pub struct Snapshot<'a> {
        pub(crate) repo: &'a str,
    }

    impl<'de> DeserializeSeed<'de> for Snapshot<'de> {
        type Value = Vec<SnapshotMeta>;

        fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
        where
            D: Deserializer<'de>,
        {
            struct MetadataVisitor<'a> {
                repo: &'a str,
            }

            impl<'de> Visitor<'de> for MetadataVisitor<'de> {
                type Value = Vec<SnapshotMeta>;

                fn expecting(&self, formatter: &mut Formatter) -> std::fmt::Result {
                    formatter.write_str("a map of conda metadata")
                }

                fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
                where
                    A: MapAccess<'de>,
                {
                    let mut packages = vec![];

                    while let Some(key) = map.next_key::<String>()? {
                        if key == "packages" || key == "packages.conda" {
                            packages
                                .append(&mut map.next_value_seed(Packages { repo: self.repo })?);
                        } else {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }

                    Ok(packages)
                }
            }

            deserializer.deserialize_map(MetadataVisitor { repo: self.repo })
        }
    }

    struct Packages<'a> {
        repo: &'a str,
    }

    impl<'de> DeserializeSeed<'de> for Packages<'de> {
        type Value = Vec<SnapshotMeta>;

        fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
        where
            D: Deserializer<'de>,
        {
            struct PackagesVisitor<'a> {
                repo: &'a str,
            }

            impl<'de> Visitor<'de> for PackagesVisitor<'de> {
                type Value = Vec<SnapshotMeta>;

                fn expecting(&self, formatter: &mut Formatter) -> std::fmt::Result {
                    formatter.write_str("a map of conda packages")
                }

                fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
                where
                    A: MapAccess<'de>,
                {
                    let mut packages = vec![];

                    while let Some(key) = map.next_key::<String>()? {
                        packages.push(map.next_value_seed(Package {
                            repo: self.repo,
                            name: key,
                        })?);
                    }

                    Ok(packages)
                }
            }

            deserializer.deserialize_map(PackagesVisitor { repo: self.repo })
        }
    }

    struct Package<'a> {
        repo: &'a str,
        name: String,
    }

    impl<'de> DeserializeSeed<'de> for Package<'de> {
        type Value = SnapshotMeta;

        fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
        where
            D: Deserializer<'de>,
        {
            struct PackageVisitor<'a> {
                repo: &'a str,
                name: String,
            }

            impl<'de> Visitor<'de> for PackageVisitor<'de> {
                type Value = SnapshotMeta;

                fn expecting(&self, formatter: &mut Formatter) -> std::fmt::Result {
                    formatter.write_str("a map representing a single conda package")
                }

                fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
                where
                    A: MapAccess<'de>,
                {
                    let mut size = None;
                    let mut sha256 = None;
                    while let Some(key) = map.next_key::<String>()? {
                        if key == "size" {
                            size = Some(map.next_value::<u64>()?);
                        } else if key == "sha256" {
                            sha256 = Some(map.next_value::<String>()?);
                        } else {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }

                    Ok(SnapshotMeta {
                        key: format!("{}/{}", self.repo, self.name),
                        size,
                        last_modified: None,
                        checksum_method: sha256.as_ref().map(|_| "sha256".to_string()),
                        checksum: sha256,
                        ..Default::default()
                    })
                }
            }

            deserializer.deserialize_map(PackageVisitor {
                repo: self.repo,
                name: self.name,
            })
        }
    }
}

const OPTIONAL_REPODATA_PROBE_TIMEOUT: Duration = Duration::from_secs(30);

async fn optional_repodata_exists(
    client: &reqwest::Client,
    url: &str,
    logger: &slog::Logger,
) -> bool {
    match client
        .head(url)
        .timeout(OPTIONAL_REPODATA_PROBE_TIMEOUT)
        .send()
        .await
    {
        Ok(resp) => resp.status().is_success(),
        Err(err) => {
            warn!(logger, "failed to probe optional {}: {:?}", url, err);
            false
        }
    }
}

impl Conda {
    pub fn new(config: CondaConfig) -> Self {
        let content = std::fs::read(&config.repo_config).unwrap();
        let repos = serde_yaml::from_str(std::str::from_utf8(&content).unwrap()).unwrap();
        Self { config, repos }
    }
}

impl std::fmt::Debug for Conda {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.config.fmt(f)
    }
}

#[async_trait]
impl SnapshotStorage<SnapshotMeta> for Conda {
    async fn snapshot(
        &mut self,
        mission: Mission,
        _config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotMeta>> {
        let logger = mission.logger;
        let progress = mission.progress;
        let client = mission.client;

        let exclude: Arc<HashSet<String>> = Arc::new(self.repos.exclude.iter().cloned().collect());

        let fetch = |repo: String| {
            info!(logger, "fetching {}", repo);
            let progress = progress.clone();
            let base = self.repos.base.clone();
            let client = client.clone();
            let logger = logger.clone();
            let probe_logger = logger.clone();
            let exclude = exclude.clone();
            let repo_ = repo.clone();

            let future = async move {
                let mut snapshot = vec![];
                let repodata = format!("{}/{}/repodata.json", base, repo);
                let stream = client
                    .get(&repodata)
                    .send()
                    .await?
                    .bytes_stream()
                    .map_err(io::Error::other);
                let reader = SyncIoBridge::new(StreamReader::new(stream));
                let mut packages = {
                    let repo = repo.clone();
                    tokio::task::spawn_blocking(move || {
                        let mut deserializer = serde_json::de::Deserializer::from_reader(reader);
                        de::Snapshot { repo: &repo }.deserialize(&mut deserializer)
                    })
                    .await
                    .expect("task panicked")?
                };
                if !exclude.is_empty() {
                    packages.retain(|pkg| {
                        if exclude.contains(&pkg.key) {
                            warn!(
                                probe_logger,
                                "excluding configured conda package: {}", pkg.key
                            );
                            false
                        } else {
                            true
                        }
                    });
                }
                snapshot.append(&mut packages);

                // current_repodata.json is an optional reduced index; retired channels and
                // platforms may omit it while still publishing canonical repodata.json.
                let current_repodata = format!("{}/{}/current_repodata.json", base, repo);
                let current_repodata_status = client.head(&current_repodata).send().await?.status();

                progress.set_message(&repo);
                snapshot.append(&mut vec![
                    SnapshotMeta::force(format!("{}/repodata.json", repo)),
                    SnapshotMeta::force(format!("{}/repodata.json.bz2", repo)),
                ]);
                match current_repodata_status {
                    reqwest::StatusCode::NOT_FOUND => {}
                    status if status.is_success() => snapshot.push(SnapshotMeta::force(format!(
                        "{}/current_repodata.json",
                        repo
                    ))),
                    status => return Err(Error::HTTPError(status)),
                }
                let repodata_zst = format!("{}/{}/repodata.json.zst", base, repo);
                if optional_repodata_exists(&client, &repodata_zst, &probe_logger).await {
                    snapshot.push(SnapshotMeta::force(format!("{}/repodata.json.zst", repo)));
                }
                Ok::<_, Error>(snapshot)
            };

            async move {
                let result = future.await;
                if let Err(err) = result.as_ref() {
                    warn!(logger, "failed to fetch {}: {:?}", repo_, err);
                }
                result
            }
        };

        let snapshots = stream::iter(self.repos.repos.clone())
            .map(fetch)
            .buffer_unordered(4)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();

        Ok(snapshots)
    }

    fn info(&self) -> String {
        format!("conda, {:?}", self.config)
    }
}

#[async_trait]
impl SourceStorage<SnapshotMeta, TransferURL> for Conda {
    async fn get_object(&self, snapshot: &SnapshotMeta, _mission: &Mission) -> Result<TransferURL> {
        Ok(TransferURL(format!("{}/{}", self.repos.base, snapshot.key)))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use indicatif::ProgressBar;
    use reqwest::Client;
    use slog::{Discard, Logger, o};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;

    use crate::traits::Metadata;

    use super::*;

    const SAMPLE_REPODATA: &str = r#"{
        "packages": {
            "pkg-1.0-0.tar.bz2": {"size": 123, "sha256": "aaa"}
        },
        "packages.conda": {
            "pkg-2.0-0.conda": {"size": 456, "sha256": "bbb"}
        }
    }"#;

    async fn spawn_conda_server(
        routes: Vec<(&'static str, &'static str, u16, &'static str)>,
    ) -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let request_count = routes.len();
        let routes = routes
            .into_iter()
            .map(|(method, path, status, body)| ((method, path), (status, body)))
            .collect::<HashMap<_, _>>();
        let server = tokio::spawn(async move {
            for _ in 0..request_count {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0; 2048];
                while !request.ends_with(b"\r\n\r\n") {
                    let read = socket.read(&mut buffer).await.unwrap();
                    assert!(read > 0);
                    request.extend_from_slice(&buffer[..read]);
                }
                let request = String::from_utf8(request).unwrap();
                let mut first_line = request.lines().next().unwrap().split_whitespace();
                let method = first_line.next().unwrap();
                let path = first_line.next().unwrap();
                let (status, body) = routes
                    .get(&(method, path))
                    .unwrap_or_else(|| panic!("unexpected conda request: {method} {path}"));
                let resp = if method == "HEAD" {
                    format!(
                        "HTTP/1.1 {status} Fixture\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                } else {
                    format!(
                        "HTTP/1.1 {status} Fixture\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                };
                socket.write_all(resp.as_bytes()).await.unwrap();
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

    fn test_conda(base: String, repos: Vec<&str>) -> Conda {
        Conda {
            config: CondaConfig {
                repo_config: "test.yaml".to_string(),
            },
            repos: CondaRepos {
                base,
                repos: repos.into_iter().map(str::to_string).collect(),
                exclude: vec![],
            },
        }
    }

    #[tokio::test]
    async fn snapshot_handles_optional_current_and_zst_repodata() {
        let (base, server) = spawn_conda_server(vec![
            (
                "GET",
                "/conda-forge/linux-64/repodata.json",
                200,
                SAMPLE_REPODATA,
            ),
            (
                "HEAD",
                "/conda-forge/linux-64/current_repodata.json",
                200,
                "",
            ),
            ("HEAD", "/conda-forge/linux-64/repodata.json.zst", 200, ""),
        ])
        .await;
        let mut conda = test_conda(base.clone(), vec!["conda-forge/linux-64"]);
        let mission = test_mission();
        let items = conda
            .snapshot(
                mission.clone(),
                &SnapshotConfig {
                    concurrent_resolve: 1,
                },
            )
            .await
            .unwrap();
        server.await.unwrap();

        let keys: Vec<&str> = items.iter().map(|item| item.key.as_str()).collect();
        assert!(keys.contains(&"conda-forge/linux-64/current_repodata.json"));
        let zst = items
            .iter()
            .find(|item| item.key == "conda-forge/linux-64/repodata.json.zst")
            .expect("repodata.json.zst should be present");
        assert!(zst.flags.force && zst.flags.force_last && zst.priority() == -1);
        assert_eq!(
            conda.get_object(zst, &mission).await.unwrap().0,
            format!("{base}/conda-forge/linux-64/repodata.json.zst")
        );

        let (base, server) = spawn_conda_server(vec![
            (
                "GET",
                "/legacy/linux-64/repodata.json",
                200,
                SAMPLE_REPODATA,
            ),
            ("HEAD", "/legacy/linux-64/current_repodata.json", 404, ""),
            ("HEAD", "/legacy/linux-64/repodata.json.zst", 404, ""),
        ])
        .await;
        let items = test_conda(base, vec!["legacy/linux-64"])
            .snapshot(
                test_mission(),
                &SnapshotConfig {
                    concurrent_resolve: 1,
                },
            )
            .await
            .unwrap();
        server.await.unwrap();

        let keys: Vec<&str> = items.iter().map(|item| item.key.as_str()).collect();
        assert!(keys.contains(&"legacy/linux-64/repodata.json"));
        assert!(keys.contains(&"legacy/linux-64/repodata.json.bz2"));
        assert!(!keys.contains(&"legacy/linux-64/current_repodata.json"));
        assert!(!keys.contains(&"legacy/linux-64/repodata.json.zst"));
    }

    #[tokio::test]
    async fn snapshot_propagates_current_repodata_server_errors() {
        let (base, server) = spawn_conda_server(vec![
            (
                "GET",
                "/channel/linux-64/repodata.json",
                200,
                r#"{"packages":{}}"#,
            ),
            ("HEAD", "/channel/linux-64/current_repodata.json", 500, ""),
        ])
        .await;
        let result = test_conda(base, vec!["channel/linux-64"])
            .snapshot(
                test_mission(),
                &SnapshotConfig {
                    concurrent_resolve: 1,
                },
            )
            .await;
        server.await.unwrap();
        assert!(matches!(
            result,
            Err(Error::HTTPError(reqwest::StatusCode::INTERNAL_SERVER_ERROR))
        ));
    }

    #[tokio::test]
    async fn snapshot_excludes_configured_packages() {
        let (base, server) = spawn_conda_server(vec![
            (
                "GET",
                "/bioconda/noarch/repodata.json",
                200,
                SAMPLE_REPODATA,
            ),
            ("HEAD", "/bioconda/noarch/current_repodata.json", 404, ""),
            ("HEAD", "/bioconda/noarch/repodata.json.zst", 404, ""),
        ])
        .await;
        let mut conda = test_conda(base, vec!["bioconda/noarch"]);
        conda.repos.exclude = vec!["bioconda/noarch/pkg-1.0-0.tar.bz2".to_string()];

        let items = conda
            .snapshot(
                test_mission(),
                &SnapshotConfig {
                    concurrent_resolve: 1,
                },
            )
            .await
            .unwrap();
        server.await.unwrap();

        let keys: Vec<&str> = items.iter().map(|item| item.key.as_str()).collect();
        assert!(!keys.contains(&"bioconda/noarch/pkg-1.0-0.tar.bz2"));
        assert!(keys.contains(&"bioconda/noarch/pkg-2.0-0.conda"));
    }

    #[test]
    fn yaml_deserializes_with_and_without_exclude() {
        let without_exclude: CondaRepos =
            serde_yaml::from_str("base: https://example.com\nrepos:\n  - main/noarch\n").unwrap();
        assert!(without_exclude.exclude.is_empty());

        let with_exclude: CondaRepos = serde_yaml::from_str(
            "base: https://example.com\nrepos:\n  - bioconda/noarch\nexclude:\n  - bioconda/noarch/broken.tar.bz2\n",
        )
        .unwrap();
        assert_eq!(with_exclude.exclude, vec!["bioconda/noarch/broken.tar.bz2"]);
    }
}
