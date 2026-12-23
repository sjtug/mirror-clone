use std::collections::{BTreeSet, HashSet};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flate2::read::GzDecoder;
use futures_util::{StreamExt, TryStreamExt, stream};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use slog::{info, warn};
use structopt::StructOpt;

use crate::common::{Mission, SnapshotConfig, TransferURL};
use crate::error::{Error, Result};
use crate::metadata::SnapshotMeta;
use crate::traits::{SnapshotStorage, SourceStorage};

const STATE_VERSION: u32 = 1;
const PACKAGE_FETCH_MAX_ATTEMPTS: usize = 3;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct DartSyncState {
    version: u32,
    /// UTC Unix timestamp when the most recent successful sync began.
    last_sync_unix: i64,
    /// UTC Unix timestamp when the most recent successful full sync began.
    last_full_sync_unix: i64,
}

fn archive_key(
    api_base: &str,
    package_name: &str,
    version_name: &str,
    archive_url: &str,
) -> Option<String> {
    let api_base = api_base.trim_end_matches('/');
    let api_prefix = format!("{}/", api_base);
    let legacy_archive_prefix = format!("{}/api/packages/", api_base);

    if let Some(key) = archive_url.strip_prefix(&legacy_archive_prefix) {
        return Some(key.to_string());
    }

    if archive_url.starts_with(&api_prefix)
        || archive_url.starts_with("https://pub.dev/")
        || archive_url.starts_with("https://pub.dartlang.org/")
        || archive_url.starts_with("https://storage.googleapis.com/")
    {
        return Some(format!(
            "packages/{}/versions/{}.tar.gz",
            package_name, version_name
        ));
    }

    None
}

fn archive_download_url(base: &str, api_base: &str, key: &str) -> String {
    let base = base.trim_end_matches('/');
    let api_base = api_base.trim_end_matches('/');
    if base == api_base
        && let Some(rest) = key.strip_prefix("packages/")
        && let Some((pkg, ver_tar)) = rest.split_once("/versions/")
        && let Some(ver) = ver_tar.strip_suffix(".tar.gz")
    {
        return format!(
            "{}/api/archives/{}-{}.tar.gz",
            base,
            pkg,
            urlencoding::encode(ver)
        );
    }
    format!("{}/{}", base, key)
}

fn resolve_next_url(api_base: &str, next: &str) -> String {
    if next.starts_with("http://") || next.starts_with("https://") {
        next.to_string()
    } else if next.starts_with('/') {
        format!("{}{}", api_base.trim_end_matches('/'), next)
    } else {
        format!("{}/{}", api_base.trim_end_matches('/'), next)
    }
}

fn parse_valid_sha256(value: Option<&Value>) -> Option<String> {
    let s = value?.as_str()?;
    if s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(s.to_ascii_lowercase())
    } else {
        None
    }
}

fn decode_maybe_gzip_json(bytes: &[u8]) -> Result<Value> {
    let decoded = if bytes.len() >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b {
        let mut decoder = GzDecoder::new(bytes);
        let mut buf = Vec::new();
        decoder.read_to_end(&mut buf)?;
        buf
    } else {
        bytes.to_vec()
    };
    Ok(serde_json::from_slice(&decoded)?)
}

fn load_state(path: &Path, logger: &slog::Logger) -> Option<DartSyncState> {
    match std::fs::read_to_string(path) {
        Ok(content) => match serde_json::from_str::<DartSyncState>(&content) {
            Ok(state) if state.version == STATE_VERSION => Some(state),
            Ok(state) => {
                warn!(
                    logger,
                    "ignoring dart-pub state file with unsupported version {}", state.version
                );
                None
            }
            Err(err) => {
                warn!(
                    logger,
                    "failed to parse dart-pub state file {}: {:?}",
                    path.display(),
                    err
                );
                None
            }
        },
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => {
            warn!(
                logger,
                "failed to read dart-pub state file {}: {:?}",
                path.display(),
                err
            );
            None
        }
    }
}

fn save_state_atomic(path: &Path, state: &DartSyncState) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let tmp_name = format!(
        ".{}.tmp.{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("dart-state"),
        std::process::id()
    );
    let tmp_path = path
        .parent()
        .map(|p| p.join(&tmp_name))
        .unwrap_or_else(|| PathBuf::from(&tmp_name));
    let payload = serde_json::to_vec_pretty(state)?;
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp_path)?;
        f.write_all(&payload)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp_path, path)?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CompactPackageCache {
    packages: Vec<String>,
    #[serde(rename = "nextUrl", default)]
    next_url: Option<String>,
}

fn load_compact_cache(path: &Path, logger: &slog::Logger) -> Option<BTreeSet<String>> {
    match std::fs::read_to_string(path) {
        Ok(content) => match serde_json::from_str::<CompactPackageCache>(&content) {
            Ok(cache) if !cache.packages.is_empty() => Some(cache.packages.into_iter().collect()),
            Ok(_) => None,
            Err(err) => {
                warn!(
                    logger,
                    "failed to parse dart-pub compact cache {}: {:?}",
                    path.display(),
                    err
                );
                None
            }
        },
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => {
            warn!(
                logger,
                "failed to read dart-pub compact cache {}: {:?}",
                path.display(),
                err
            );
            None
        }
    }
}

fn save_compact_cache_atomic(path: &Path, packages: &[String]) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let tmp_name = format!(
        ".{}.tmp.{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("dart-compact"),
        std::process::id()
    );
    let tmp_path = path
        .parent()
        .map(|p| p.join(&tmp_name))
        .unwrap_or_else(|| PathBuf::from(&tmp_name));
    let payload = serde_json::to_vec(&CompactPackageCache {
        packages: packages.to_vec(),
        next_url: None,
    })?;
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp_path)?;
        f.write_all(&payload)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp_path, path)?;
    Ok(())
}

/// Guard against deleting a large portion of the mirror if upstream returns a
/// truncated/empty `?compact=1` response.
fn is_safe_compact_diff(prev: &BTreeSet<String>, curr: &BTreeSet<String>) -> bool {
    if curr.is_empty() {
        return false;
    }
    let removed = prev.difference(curr).count();
    !(removed > 1000 && removed.saturating_mul(20) > prev.len())
}

struct PackageFetchResult {
    archives: Vec<SnapshotMeta>,
    max_published_unix: Option<i64>,
}

async fn fetch_package_meta(
    client: &reqwest::Client,
    api_base: &str,
    name: &str,
    logger: &slog::Logger,
) -> Result<Option<PackageFetchResult>> {
    let url = format!("{}/api/packages/{}", api_base.trim_end_matches('/'), name);
    let mut last_err: Option<Error> = None;

    for attempt in 1..=PACKAGE_FETCH_MAX_ATTEMPTS {
        let resp = match client.get(&url).send().await {
            Ok(resp) => resp,
            Err(err) => {
                last_err = Some(err.into());
                if attempt < PACKAGE_FETCH_MAX_ATTEMPTS {
                    tokio::time::sleep(Duration::from_secs(attempt as u64)).await;
                }
                continue;
            }
        };

        let status = resp.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            last_err = Some(Error::HTTPError(status));
            if (status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS)
                && attempt < PACKAGE_FETCH_MAX_ATTEMPTS
            {
                tokio::time::sleep(Duration::from_secs(attempt as u64)).await;
                continue;
            }
            break;
        }

        let body = match resp.text().await {
            Ok(body) => body,
            Err(err) => {
                last_err = Some(err.into());
                if attempt < PACKAGE_FETCH_MAX_ATTEMPTS {
                    tokio::time::sleep(Duration::from_secs(attempt as u64)).await;
                }
                continue;
            }
        };

        let data: Value = serde_json::from_str(&body)?;
        let Some(versions) = data.get("versions").and_then(|v| v.as_array()) else {
            return Err(Error::ProcessError(format!(
                "missing 'versions' array in package metadata for {}",
                name
            )));
        };

        let mut archives = Vec::with_capacity(versions.len());
        let mut max_published_unix: Option<i64> = None;

        for version in versions {
            if let Some(published_str) = version.get("published").and_then(|v| v.as_str())
                && let Ok(dt) = DateTime::parse_from_rfc3339(published_str)
            {
                let ts = dt.timestamp();
                max_published_unix = Some(match max_published_unix {
                    Some(prev) => prev.max(ts),
                    None => ts,
                });
            }

            let Some(version_name) = version.get("version").and_then(|v| v.as_str()) else {
                continue;
            };
            let Some(archive_url) = version.get("archive_url").and_then(|v| v.as_str()) else {
                continue;
            };
            let Some(key) = archive_key(api_base, name, version_name, archive_url) else {
                warn!(
                    logger,
                    "unexpected archive_url for {} {}: {}", name, version_name, archive_url
                );
                continue;
            };

            let sha256 = parse_valid_sha256(version.get("archive_sha256"));
            let checksum_method = sha256.as_ref().map(|_| "sha256".to_string());

            archives.push(SnapshotMeta {
                key,
                checksum_method,
                checksum: sha256,
                ..Default::default()
            });
        }

        return Ok(Some(PackageFetchResult {
            archives,
            max_published_unix,
        }));
    }

    Err(last_err.unwrap_or_else(|| Error::ProcessError(format!("failed to fetch {}", url))))
}

async fn fetch_packages_page(
    client: &reqwest::Client,
    api_base: &str,
    url: &str,
) -> Result<(Vec<String>, Option<String>)> {
    let resp = client.get(url).send().await?;
    let status = resp.status();
    if !status.is_success() {
        return Err(Error::HTTPError(status));
    }
    let body = resp.text().await?;
    let data: Value = serde_json::from_str(&body)?;
    let packages = data
        .get("packages")
        .and_then(|v| v.as_array())
        .ok_or_else(|| Error::ProcessError(format!("missing 'packages' array from {}", url)))?;

    let mut names = Vec::with_capacity(packages.len());
    for pkg in packages {
        if let Some(name) = pkg.get("name").and_then(|v| v.as_str()) {
            names.push(name.to_string());
        }
    }

    let next_url = data
        .get("next_url")
        .or_else(|| data.get("nextUrl"))
        .and_then(|v| v.as_str())
        .map(|next| resolve_next_url(api_base, next));

    Ok((names, next_url))
}

async fn fetch_all_package_names_compact(
    client: &reqwest::Client,
    api_base: &str,
) -> Result<Vec<String>> {
    let mut next_url = Some(format!(
        "{}/api/packages?compact=1",
        api_base.trim_end_matches('/')
    ));
    let mut names = Vec::new();

    while let Some(url) = next_url {
        let resp = client
            .get(&url)
            .header(reqwest::header::ACCEPT_ENCODING, "gzip")
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            return Err(Error::HTTPError(status));
        }
        let bytes = resp.bytes().await?;
        let data = decode_maybe_gzip_json(&bytes)?;
        let packages = data
            .get("packages")
            .and_then(|v| v.as_array())
            .ok_or_else(|| Error::ProcessError(format!("missing 'packages' array from {}", url)))?;

        for pkg in packages {
            if let Some(name) = pkg.as_str() {
                names.push(name.to_string());
            } else if let Some(name) = pkg.get("name").and_then(|v| v.as_str()) {
                names.push(name.to_string());
            }
        }

        next_url = data
            .get("nextUrl")
            .or_else(|| data.get("next_url"))
            .and_then(|v| v.as_str())
            .map(|next| resolve_next_url(api_base, next));
    }

    Ok(names)
}

#[derive(Debug, Clone, StructOpt)]
pub struct Dart {
    #[structopt(long, default_value = "https://mirrors.tuna.tsinghua.edu.cn/dart-pub")]
    pub base: String,
    #[structopt(
        long,
        default_value = "https://pub.dev",
        help = "Upstream Pub API base URL used for package discovery"
    )]
    pub api_base: String,
    #[structopt(long)]
    pub debug: bool,
    #[structopt(
        long,
        help = "Path to JSON watermark state file; enables incremental syncing via pub.dev's recently-updated package feed"
    )]
    pub state_file: Option<String>,
    #[structopt(
        long,
        help = "Path to cached decompressed ?compact=1 JSON; defaults to compact.json alongside --state-file"
    )]
    pub compact_cache_file: Option<String>,
    #[structopt(
        long,
        default_value = "7",
        help = "Days between automatic full reconciliations when --state-file is set (0 disables periodic full sync once seeded)"
    )]
    pub full_sync_interval_days: u64,
    #[structopt(
        long,
        default_value = "3600",
        help = "Safety overlap window in seconds subtracted from the saved watermark during incremental sync"
    )]
    pub incremental_overlap_secs: i64,
    #[structopt(
        long,
        default_value = "50",
        help = "Maximum /api/packages?page=N pages to inspect during incremental sync before falling back to full sync"
    )]
    pub max_incremental_pages: usize,
    #[structopt(
        long,
        help = "Force a full crawl even if --state-file has a fresh watermark"
    )]
    pub force_full: bool,
    #[structopt(
        long,
        default_value = "5",
        help = "Maximum number of confirmed upstream archive_sha256 mismatches to skip without failing the sync (0 fails on any mismatch)"
    )]
    pub max_checksum_mismatch_skips: usize,
    #[structopt(skip)]
    partial_snapshot: Arc<AtomicBool>,
    #[structopt(skip)]
    pending_state: Arc<Mutex<Option<DartSyncState>>>,
    #[structopt(skip)]
    pending_compact: Arc<Mutex<Option<Vec<String>>>>,
    #[structopt(skip)]
    delete_prefixes: Arc<Mutex<Vec<String>>>,
}

impl Dart {
    fn resolved_compact_cache_path(&self) -> Option<PathBuf> {
        if let Some(ref p) = self.compact_cache_file {
            return Some(PathBuf::from(p));
        }
        let state = self.state_file.as_deref()?;
        let parent = Path::new(state)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        Some(parent.join("compact.json"))
    }

    async fn snapshot_incremental(
        &self,
        mission: &Mission,
        config: &SnapshotConfig,
        state: &DartSyncState,
    ) -> Result<Option<Vec<SnapshotMeta>>> {
        let logger = &mission.logger;
        let progress = &mission.progress;
        let client = &mission.client;

        let cutoff_unix = state
            .last_sync_unix
            .saturating_sub(self.incremental_overlap_secs.max(0));
        info!(
            logger,
            "starting incremental dart-pub sync (watermark={}, overlap={}s, cutoff={}, max_pages={})",
            state.last_sync_unix,
            self.incremental_overlap_secs,
            cutoff_unix,
            self.max_incremental_pages
        );

        let mut compact_added: Vec<String> = Vec::new();
        let mut compact_removed: Vec<String> = Vec::new();

        if let Some(compact_path) = self.resolved_compact_cache_path() {
            match fetch_all_package_names_compact(client, &self.api_base).await {
                Ok(curr_names) if !curr_names.is_empty() => {
                    let curr_set: BTreeSet<String> = curr_names.into_iter().collect();
                    if let Some(prev_set) = load_compact_cache(&compact_path, logger) {
                        if is_safe_compact_diff(&prev_set, &curr_set) {
                            compact_added = curr_set.difference(&prev_set).cloned().collect();
                            compact_removed = prev_set.difference(&curr_set).cloned().collect();
                            info!(
                                logger,
                                "compact index diff: {} packages ({} added, {} removed)",
                                curr_set.len(),
                                compact_added.len(),
                                compact_removed.len()
                            );
                            *self.pending_compact.lock().unwrap() =
                                Some(curr_set.into_iter().collect());
                        } else {
                            warn!(
                                logger,
                                "refusing suspicious compact index drop (prev={}, curr={}); skipping incremental removals and keeping previous cache",
                                prev_set.len(),
                                curr_set.len()
                            );
                        }
                    } else {
                        info!(
                            logger,
                            "no previous compact cache at {}; seeding {} packages on completion",
                            compact_path.display(),
                            curr_set.len()
                        );
                        *self.pending_compact.lock().unwrap() =
                            Some(curr_set.into_iter().collect());
                    }
                }
                Ok(_) => {
                    warn!(
                        logger,
                        "compact endpoint returned empty list; skipping compact diff"
                    );
                }
                Err(err) => {
                    warn!(
                        logger,
                        "failed to fetch compact package list ({:?}); continuing watermark pagination without compact diff",
                        err
                    );
                }
            }
        }

        let mut next_url = Some(format!(
            "{}/api/packages",
            self.api_base.trim_end_matches('/')
        ));
        let mut seen_packages = HashSet::new();
        let mut all_archives = Vec::new();
        let mut reached_cutoff = false;

        for page in 1..=self.max_incremental_pages {
            let Some(url) = next_url.take() else {
                reached_cutoff = true;
                break;
            };

            let (raw_names, next) = fetch_packages_page(client, &self.api_base, &url).await?;
            next_url = next;

            let page_names: Vec<String> = raw_names
                .into_iter()
                .filter(|name| seen_packages.insert(name.clone()))
                .collect();

            if page_names.is_empty() {
                if next_url.is_none() {
                    reached_cutoff = true;
                    break;
                }
                continue;
            }

            progress.set_message(&format!(
                "incremental page {} ({} packages so far)",
                page,
                seen_packages.len()
            ));

            let results: Vec<Option<PackageFetchResult>> =
                stream::iter(page_names.into_iter().map(|name| {
                    let client = client.clone();
                    let api_base = self.api_base.clone();
                    let logger = logger.clone();
                    async move { fetch_package_meta(&client, &api_base, &name, &logger).await }
                }))
                .buffer_unordered(config.concurrent_resolve)
                .try_collect()
                .await?;

            let mut page_max_published: Option<i64> = None;
            for result in results.into_iter().flatten() {
                if let Some(ts) = result.max_published_unix {
                    page_max_published = Some(match page_max_published {
                        Some(prev) => prev.max(ts),
                        None => ts,
                    });
                }
                all_archives.extend(result.archives);
            }

            if let Some(max_ts) = page_max_published
                && max_ts < cutoff_unix
            {
                info!(
                    logger,
                    "incremental cutoff reached on page {} (page_max_published={} < cutoff={}); inspected {} packages, {} archives",
                    page,
                    max_ts,
                    cutoff_unix,
                    seen_packages.len(),
                    all_archives.len()
                );
                reached_cutoff = true;
                break;
            }

            if next_url.is_none() {
                reached_cutoff = true;
                break;
            }
        }

        if !reached_cutoff {
            warn!(
                logger,
                "incremental sync did not reach cutoff within {} pages ({} packages); falling back to full sync",
                self.max_incremental_pages,
                seen_packages.len()
            );
            *self.pending_compact.lock().unwrap() = None;
            return Ok(None);
        }

        let extra_added: Vec<String> = compact_added
            .into_iter()
            .filter(|name| seen_packages.insert(name.clone()))
            .collect();
        if !extra_added.is_empty() {
            info!(
                logger,
                "fetching {} newly added package(s) from compact diff beyond paginated window",
                extra_added.len()
            );
            let added_results: Vec<Option<PackageFetchResult>> =
                stream::iter(extra_added.into_iter().map(|name| {
                    let client = client.clone();
                    let api_base = self.api_base.clone();
                    let logger = logger.clone();
                    async move { fetch_package_meta(&client, &api_base, &name, &logger).await }
                }))
                .buffer_unordered(config.concurrent_resolve)
                .try_collect()
                .await?;
            for result in added_results.into_iter().flatten() {
                all_archives.extend(result.archives);
            }
        }

        *self.delete_prefixes.lock().unwrap() = compact_removed
            .into_iter()
            .map(|name| format!("packages/{}/", name))
            .collect();

        progress.finish_with_message("done");
        Ok(Some(all_archives))
    }

    async fn snapshot_full(
        &self,
        mission: &Mission,
        config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotMeta>> {
        let logger = &mission.logger;
        let progress = &mission.progress;
        let client = &mission.client;

        info!(logger, "fetching full dart-pub package list...");
        let mut package_names = match fetch_all_package_names_compact(client, &self.api_base).await
        {
            Ok(names) if !names.is_empty() => {
                info!(
                    logger,
                    "fetched {} package names via compact endpoint",
                    names.len()
                );
                names
            }
            Ok(_) => {
                warn!(
                    logger,
                    "compact package list returned empty; falling back to paginated listing"
                );
                self.fetch_all_package_names_paginated(mission).await?
            }
            Err(err) => {
                warn!(
                    logger,
                    "compact package list failed ({:?}); falling back to paginated listing", err
                );
                self.fetch_all_package_names_paginated(mission).await?
            }
        };

        if !self.debug && self.resolved_compact_cache_path().is_some() && !package_names.is_empty()
        {
            let sorted_unique: Vec<String> = package_names
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            *self.pending_compact.lock().unwrap() = Some(sorted_unique);
        }

        if self.debug {
            package_names.truncate(100);
        }

        progress.inc_length(package_names.len() as u64);

        let snapshots: Result<Vec<Vec<SnapshotMeta>>> =
            stream::iter(package_names.into_iter().map(|name| {
                let client = client.clone();
                let api_base = self.api_base.clone();
                let progress = progress.clone();
                let logger = logger.clone();
                async move {
                    progress.set_message(&name);
                    let res = match fetch_package_meta(&client, &api_base, &name, &logger).await {
                        Ok(Some(pkg)) => Ok(pkg.archives),
                        Ok(None) => Ok(vec![]),
                        Err(err) => {
                            warn!(
                                logger,
                                "failed to fetch package meta for {}: {:?}", name, err
                            );
                            Ok(vec![])
                        }
                    };
                    progress.inc(1);
                    res
                }
            }))
            .buffer_unordered(config.concurrent_resolve)
            .try_collect()
            .await;

        let snapshot: Vec<_> = snapshots?.into_iter().flatten().collect();

        progress.finish_with_message("done");
        Ok(snapshot)
    }

    async fn fetch_all_package_names_paginated(&self, mission: &Mission) -> Result<Vec<String>> {
        let progress = &mission.progress;
        let client = &mission.client;

        let mut next_url = Some(format!(
            "{}/api/packages",
            self.api_base.trim_end_matches('/')
        ));
        let mut package_names = Vec::new();
        let mut page: usize = 1;

        while let Some(url) = next_url {
            let (names, next) = fetch_packages_page(client, &self.api_base, &url).await?;
            package_names.extend(names);
            next_url = next;
            progress.set_message(&format!(
                "fetching page {}, total packages = {}",
                page,
                package_names.len()
            ));
            page += 1;
        }

        Ok(package_names)
    }
}

#[async_trait]
impl SnapshotStorage<SnapshotMeta> for Dart {
    async fn snapshot(
        &mut self,
        mission: Mission,
        config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotMeta>> {
        let run_started_unix = Utc::now().timestamp();
        self.partial_snapshot.store(false, Ordering::SeqCst);
        *self.pending_state.lock().unwrap() = None;
        *self.pending_compact.lock().unwrap() = None;
        self.delete_prefixes.lock().unwrap().clear();

        let existing_state = self
            .state_file
            .as_deref()
            .and_then(|p| load_state(Path::new(p), &mission.logger));

        let full_due = match (&existing_state, self.full_sync_interval_days) {
            (None, _) => true,
            (Some(_), 0) => false,
            (Some(state), days) => {
                let interval_secs = (days as i64).saturating_mul(86_400);
                run_started_unix.saturating_sub(state.last_full_sync_unix) >= interval_secs
            }
        };

        let should_try_incremental = self.state_file.is_some()
            && !self.force_full
            && !self.debug
            && !full_due
            && existing_state.is_some();

        if should_try_incremental && let Some(ref state) = existing_state {
            if let Some(snapshot) = self.snapshot_incremental(&mission, config, state).await? {
                self.partial_snapshot.store(true, Ordering::SeqCst);
                *self.pending_state.lock().unwrap() = Some(DartSyncState {
                    version: STATE_VERSION,
                    last_sync_unix: run_started_unix,
                    last_full_sync_unix: state.last_full_sync_unix,
                });
                return Ok(snapshot);
            }
        } else if self.state_file.is_some() {
            info!(
                mission.logger,
                "running full dart-pub sync (force_full={}, state_present={}, full_due={})",
                self.force_full,
                existing_state.is_some(),
                full_due
            );
        }

        let snapshot = self.snapshot_full(&mission, config).await?;
        self.partial_snapshot.store(false, Ordering::SeqCst);
        if self.state_file.is_some() && !self.debug {
            *self.pending_state.lock().unwrap() = Some(DartSyncState {
                version: STATE_VERSION,
                last_sync_unix: run_started_unix,
                last_full_sync_unix: run_started_unix,
            });
        }
        Ok(snapshot)
    }

    fn is_partial_snapshot(&self) -> bool {
        self.partial_snapshot.load(Ordering::SeqCst)
    }

    fn incremental_delete_prefixes(&self) -> Vec<String> {
        self.delete_prefixes.lock().unwrap().clone()
    }

    fn allow_missing_on_get(&self, key: &str) -> bool {
        key.starts_with("packages/") && key.contains("/versions/") && key.ends_with(".tar.gz")
    }

    fn max_skipped_checksum_mismatches(&self) -> usize {
        self.max_checksum_mismatch_skips
    }

    async fn on_transfer_complete(&self, dry_run: bool) -> Result<()> {
        if dry_run {
            return Ok(());
        }
        if let Some(compact_path) = self.resolved_compact_cache_path() {
            let compact = self.pending_compact.lock().unwrap().clone();
            if let Some(packages) = compact {
                save_compact_cache_atomic(&compact_path, &packages)?;
            }
        }
        if let Some(ref path) = self.state_file {
            let state = self.pending_state.lock().unwrap().clone();
            if let Some(state) = state {
                save_state_atomic(Path::new(path), &state)?;
            }
        }
        Ok(())
    }

    fn info(&self) -> String {
        format!("dart, {:?}", self)
    }
}

#[async_trait]
impl SourceStorage<SnapshotMeta, TransferURL> for Dart {
    async fn get_object(&self, snapshot: &SnapshotMeta, _mission: &Mission) -> Result<TransferURL> {
        Ok(TransferURL(archive_download_url(
            &self.base,
            &self.api_base,
            &snapshot.key,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checksum_pipe::ChecksumPipe;
    use crate::file_backend::FileBackend;
    use crate::simple_diff_transfer::{SimpleDiffTransfer, SimpleDiffTransferConfig};
    use crate::stream_pipe::ByteStreamPipe;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use sha2::{Digest, Sha256};
    use std::collections::HashMap;
    use std::io::Write;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn sha256_hex(data: &[u8]) -> String {
        format!("{:x}", Sha256::digest(data))
    }

    fn gzip_bytes(data: &[u8]) -> Vec<u8> {
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(data).unwrap();
        enc.finish().unwrap()
    }

    async fn spawn_mock_pub_server(
        routes: HashMap<String, (u16, Vec<u8>, Option<String>)>,
    ) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{}", addr);
        let hits = Arc::new(Mutex::new(Vec::new()));
        let hits_bg = hits.clone();
        let routes = Arc::new(routes);

        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let routes = routes.clone();
                let hits = hits_bg.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let Ok(n) = stream.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("/")
                        .to_string();
                    hits.lock().unwrap().push(path.clone());

                    let (status, body, content_encoding) =
                        routes
                            .get(&path)
                            .cloned()
                            .unwrap_or((404, b"not found".to_vec(), None));

                    let status_text = match status {
                        200 => "OK",
                        404 => "Not Found",
                        _ => "Error",
                    };
                    let mut header = format!(
                        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nLast-Modified: Mon, 23 Nov 2026 00:00:00 GMT\r\nConnection: close\r\n",
                        status,
                        status_text,
                        body.len()
                    );
                    if let Some(enc) = content_encoding {
                        header.push_str(&format!("Content-Encoding: {}\r\n", enc));
                    }
                    header.push_str("\r\n");
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                });
            }
        });

        (base_url, hits)
    }

    fn make_temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "mirror-clone-dart-test-{}-{}-{}",
            label,
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn archive_key_and_download_url_formats() {
        assert_eq!(
            archive_key(
                "https://pub.dev",
                "http",
                "0.11.0+1",
                "https://pub.dev/api/archives/http-0.11.0%2B1.tar.gz"
            ),
            Some("packages/http/versions/0.11.0+1.tar.gz".to_string())
        );
        assert_eq!(
            archive_key(
                "https://pub.dev",
                "http",
                "1.0.0",
                "https://evil.example/foo.tar.gz"
            ),
            None
        );
        assert_eq!(
            archive_download_url(
                "https://pub.dev",
                "https://pub.dev",
                "packages/http/versions/0.11.0+1.tar.gz"
            ),
            "https://pub.dev/api/archives/http-0.11.0%2B1.tar.gz"
        );
        assert_eq!(
            archive_download_url(
                "https://mirrors.tuna.tsinghua.edu.cn/dart-pub",
                "https://pub.dev",
                "packages/http/versions/0.11.0+1.tar.gz"
            ),
            "https://mirrors.tuna.tsinghua.edu.cn/dart-pub/packages/http/versions/0.11.0+1.tar.gz"
        );
    }

    #[tokio::test]
    async fn incremental_sync_stops_at_watermark_preserves_existing_and_verifies_sha256() {
        let now = Utc::now();
        let recent_ts = (now - chrono::Duration::minutes(10)).to_rfc3339();
        let old_ts = (now - chrono::Duration::hours(24)).to_rfc3339();
        let saved_watermark = (now - chrono::Duration::hours(2)).timestamp();
        let saved_full = (now - chrono::Duration::days(1)).timestamp();

        let new_tar = b"fake-tar-gz-new-package-v2";
        let new_sha = sha256_hex(new_tar);
        let old_tar = b"fake-tar-gz-old-package-v1";
        let old_sha = sha256_hex(old_tar);

        let mut routes = HashMap::new();
        routes.insert(
            "/api/packages".to_string(),
            (
                200,
                serde_json::json!({
                    "packages": [{"name": "fresh_pkg"}],
                    "next_url": "/api/packages?page=2"
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/packages?page=2".to_string(),
            (
                200,
                serde_json::json!({
                    "packages": [{"name": "stale_pkg"}],
                    "next_url": "/api/packages?page=3"
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/packages?page=3".to_string(),
            (
                200,
                serde_json::json!({
                    "packages": [{"name": "should_never_fetch"}],
                    "next_url": null
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/packages/fresh_pkg".to_string(),
            (
                200,
                serde_json::json!({
                    "name": "fresh_pkg",
                    "versions": [{
                        "version": "2.0.0+1",
                        "archive_url": "https://pub.dev/api/archives/fresh_pkg-2.0.0%2B1.tar.gz",
                        "archive_sha256": new_sha,
                        "published": recent_ts
                    }]
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/packages/stale_pkg".to_string(),
            (
                200,
                serde_json::json!({
                    "name": "stale_pkg",
                    "versions": [{
                        "version": "1.0.0",
                        "archive_url": "https://pub.dev/api/archives/stale_pkg-1.0.0.tar.gz",
                        "archive_sha256": old_sha,
                        "published": old_ts
                    }]
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/archives/fresh_pkg-2.0.0%2B1.tar.gz".to_string(),
            (200, new_tar.to_vec(), None),
        );

        let (base_url, hits) = spawn_mock_pub_server(routes).await;

        let root = make_temp_dir("incr");
        let base_dir = root.join("mirror");
        let buf_dir = root.join("buffer");
        std::fs::create_dir_all(base_dir.join("packages/stale_pkg/versions")).unwrap();
        std::fs::create_dir_all(base_dir.join("packages/unrelated_pkg/versions")).unwrap();
        std::fs::create_dir_all(&buf_dir).unwrap();
        std::fs::write(
            base_dir.join("packages/stale_pkg/versions/1.0.0.tar.gz"),
            old_tar,
        )
        .unwrap();
        std::fs::write(
            base_dir.join("packages/unrelated_pkg/versions/0.1.0.tar.gz"),
            b"keep-me",
        )
        .unwrap();

        let state_path = buf_dir.join("state.json");
        save_state_atomic(
            &state_path,
            &DartSyncState {
                version: STATE_VERSION,
                last_sync_unix: saved_watermark,
                last_full_sync_unix: saved_full,
            },
        )
        .unwrap();

        let dart = Dart {
            base: base_url.clone(),
            api_base: base_url,
            debug: false,
            state_file: Some(state_path.to_string_lossy().into_owned()),
            compact_cache_file: None,
            full_sync_interval_days: 7,
            incremental_overlap_secs: 3600,
            max_incremental_pages: 10,
            force_full: false,
            max_checksum_mismatch_skips: 0,
            partial_snapshot: Arc::new(AtomicBool::new(false)),
            pending_state: Arc::new(Mutex::new(None)),
            pending_compact: Arc::new(Mutex::new(None)),
            delete_prefixes: Arc::new(Mutex::new(Vec::new())),
        };

        let source = ChecksumPipe::new(ByteStreamPipe::new(
            dart,
            buf_dir.to_string_lossy().into_owned(),
            false,
        ));
        let target = FileBackend::new(base_dir.to_string_lossy().into_owned());
        let transfer = SimpleDiffTransfer::new(
            source,
            target,
            SimpleDiffTransferConfig {
                progress: false,
                concurrent_transfer: 2,
                no_delete: false,
                dry_run: false,
                snapshot_config: SnapshotConfig {
                    concurrent_resolve: 4,
                },
                print_plan: 10,
                force_all: false,
            },
        );

        transfer.transfer().await.unwrap();

        assert_eq!(
            std::fs::read(base_dir.join("packages/fresh_pkg/versions/2.0.0+1.tar.gz")).unwrap(),
            new_tar
        );
        assert!(
            base_dir
                .join("packages/unrelated_pkg/versions/0.1.0.tar.gz")
                .exists()
        );

        let recorded_hits = hits.lock().unwrap().clone();
        assert!(!recorded_hits.iter().any(|h| h.contains("page=3")));
        assert!(
            !recorded_hits
                .iter()
                .any(|h| h.contains("should_never_fetch"))
        );
        assert!(!recorded_hits.iter().any(|h| h.contains("stale_pkg-1.0.0")));

        let updated_state: DartSyncState =
            serde_json::from_str(&std::fs::read_to_string(&state_path).unwrap()).unwrap();
        assert!(updated_state.last_sync_unix > saved_watermark);
        assert_eq!(updated_state.last_full_sync_unix, saved_full);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn full_sync_uses_compact_gzip_and_writes_state() {
        let tar = b"compact-seeded-tar";
        let sha = sha256_hex(tar);
        let compact_json = serde_json::json!({
            "packages": ["alpha"],
            "nextUrl": null
        })
        .to_string();

        let mut routes = HashMap::new();
        routes.insert(
            "/api/packages?compact=1".to_string(),
            (
                200,
                gzip_bytes(compact_json.as_bytes()),
                Some("gzip".to_string()),
            ),
        );
        routes.insert(
            "/api/packages/alpha".to_string(),
            (
                200,
                serde_json::json!({
                    "name": "alpha",
                    "versions": [{
                        "version": "1.0.0",
                        "archive_url": "https://pub.dev/api/archives/alpha-1.0.0.tar.gz",
                        "archive_sha256": sha,
                        "published": Utc::now().to_rfc3339()
                    }]
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/archives/alpha-1.0.0.tar.gz".to_string(),
            (200, tar.to_vec(), None),
        );

        let (base_url, hits) = spawn_mock_pub_server(routes).await;

        let root = make_temp_dir("full");
        let base_dir = root.join("mirror");
        let buf_dir = root.join("buffer");
        std::fs::create_dir_all(base_dir.join("packages/obsolete/versions")).unwrap();
        std::fs::create_dir_all(&buf_dir).unwrap();
        std::fs::write(
            base_dir.join("packages/obsolete/versions/0.0.1.tar.gz"),
            b"stale",
        )
        .unwrap();

        let state_path = buf_dir.join("state.json");
        let dart = Dart {
            base: base_url.clone(),
            api_base: base_url,
            debug: false,
            state_file: Some(state_path.to_string_lossy().into_owned()),
            compact_cache_file: None,
            full_sync_interval_days: 7,
            incremental_overlap_secs: 3600,
            max_incremental_pages: 10,
            force_full: false,
            max_checksum_mismatch_skips: 0,
            partial_snapshot: Arc::new(AtomicBool::new(false)),
            pending_state: Arc::new(Mutex::new(None)),
            pending_compact: Arc::new(Mutex::new(None)),
            delete_prefixes: Arc::new(Mutex::new(Vec::new())),
        };

        let source = ChecksumPipe::new(ByteStreamPipe::new(
            dart,
            buf_dir.to_string_lossy().into_owned(),
            false,
        ));
        let target = FileBackend::new(base_dir.to_string_lossy().into_owned());
        let transfer = SimpleDiffTransfer::new(
            source,
            target,
            SimpleDiffTransferConfig {
                progress: false,
                concurrent_transfer: 2,
                no_delete: false,
                dry_run: false,
                snapshot_config: SnapshotConfig {
                    concurrent_resolve: 4,
                },
                print_plan: 10,
                force_all: false,
            },
        );

        transfer.transfer().await.unwrap();

        assert_eq!(
            std::fs::read(base_dir.join("packages/alpha/versions/1.0.0.tar.gz")).unwrap(),
            tar
        );
        assert!(
            !base_dir
                .join("packages/obsolete/versions/0.0.1.tar.gz")
                .exists()
        );
        assert!(
            hits.lock()
                .unwrap()
                .iter()
                .any(|h| h == "/api/packages?compact=1")
        );

        let state: DartSyncState =
            serde_json::from_str(&std::fs::read_to_string(&state_path).unwrap()).unwrap();
        assert_eq!(state.version, STATE_VERSION);
        assert_eq!(state.last_sync_unix, state.last_full_sync_unix);

        let compact_path = buf_dir.join("compact.json");
        let cached: CompactPackageCache =
            serde_json::from_str(&std::fs::read_to_string(&compact_path).unwrap()).unwrap();
        assert_eq!(cached.packages, vec!["alpha".to_string()]);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn incremental_overflow_falls_back_to_full_sync() {
        let now = Utc::now();
        let recent_ts = (now - chrono::Duration::minutes(5)).to_rfc3339();
        let saved_watermark = (now - chrono::Duration::hours(2)).timestamp();
        let tar = b"fallback-tar";
        let sha = sha256_hex(tar);

        let mut routes = HashMap::new();
        routes.insert(
            "/api/packages".to_string(),
            (
                200,
                serde_json::json!({
                    "packages": [{"name": "pkg_a"}],
                    "next_url": "/api/packages?page=2"
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/packages?compact=1".to_string(),
            (
                200,
                gzip_bytes(
                    serde_json::json!({"packages": ["pkg_a"], "nextUrl": null})
                        .to_string()
                        .as_bytes(),
                ),
                Some("gzip".to_string()),
            ),
        );
        routes.insert(
            "/api/packages/pkg_a".to_string(),
            (
                200,
                serde_json::json!({
                    "name": "pkg_a",
                    "versions": [{
                        "version": "1.0.0",
                        "archive_url": "https://pub.dev/api/archives/pkg_a-1.0.0.tar.gz",
                        "archive_sha256": sha,
                        "published": recent_ts
                    }]
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/archives/pkg_a-1.0.0.tar.gz".to_string(),
            (200, tar.to_vec(), None),
        );

        let (base_url, hits) = spawn_mock_pub_server(routes).await;

        let root = make_temp_dir("overflow");
        let base_dir = root.join("mirror");
        let buf_dir = root.join("buffer");
        std::fs::create_dir_all(&base_dir).unwrap();
        std::fs::create_dir_all(&buf_dir).unwrap();

        let state_path = buf_dir.join("state.json");
        save_state_atomic(
            &state_path,
            &DartSyncState {
                version: STATE_VERSION,
                last_sync_unix: saved_watermark,
                last_full_sync_unix: saved_watermark,
            },
        )
        .unwrap();

        let dart = Dart {
            base: base_url.clone(),
            api_base: base_url,
            debug: false,
            state_file: Some(state_path.to_string_lossy().into_owned()),
            compact_cache_file: None,
            full_sync_interval_days: 7,
            incremental_overlap_secs: 3600,
            max_incremental_pages: 1, // page 1 still has recent_ts >= cutoff and next_url != None -> overflow!
            force_full: false,
            max_checksum_mismatch_skips: 0,
            partial_snapshot: Arc::new(AtomicBool::new(false)),
            pending_state: Arc::new(Mutex::new(None)),
            pending_compact: Arc::new(Mutex::new(None)),
            delete_prefixes: Arc::new(Mutex::new(Vec::new())),
        };

        let source = ChecksumPipe::new(ByteStreamPipe::new(
            dart,
            buf_dir.to_string_lossy().into_owned(),
            false,
        ));
        let target = FileBackend::new(base_dir.to_string_lossy().into_owned());
        let transfer = SimpleDiffTransfer::new(
            source,
            target,
            SimpleDiffTransferConfig {
                progress: false,
                concurrent_transfer: 2,
                no_delete: false,
                dry_run: false,
                snapshot_config: SnapshotConfig {
                    concurrent_resolve: 4,
                },
                print_plan: 10,
                force_all: false,
            },
        );

        transfer.transfer().await.unwrap();

        assert!(
            hits.lock()
                .unwrap()
                .iter()
                .any(|h| h == "/api/packages?compact=1"),
            "overflow past max_incremental_pages must fall back to full sync"
        );
        let updated_state: DartSyncState =
            serde_json::from_str(&std::fs::read_to_string(&state_path).unwrap()).unwrap();
        assert!(updated_state.last_full_sync_unix > saved_watermark);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn checksum_mismatch_fails_transfer_and_does_not_advance_state() {
        let now = Utc::now();
        let recent_ts = (now - chrono::Duration::minutes(5)).to_rfc3339();
        let saved_watermark = (now - chrono::Duration::hours(2)).timestamp();
        let expected_sha = sha256_hex(b"expected-good-payload");

        let mut routes = HashMap::new();
        routes.insert(
            "/api/packages".to_string(),
            (
                200,
                serde_json::json!({
                    "packages": [{"name": "corrupt_pkg"}],
                    "next_url": null
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/packages/corrupt_pkg".to_string(),
            (
                200,
                serde_json::json!({
                    "name": "corrupt_pkg",
                    "versions": [{
                        "version": "1.0.0",
                        "archive_url": "https://pub.dev/api/archives/corrupt_pkg-1.0.0.tar.gz",
                        "archive_sha256": expected_sha,
                        "published": recent_ts
                    }]
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/archives/corrupt_pkg-1.0.0.tar.gz".to_string(),
            (200, b"corrupted-payload".to_vec(), None),
        );

        let (base_url, _hits) = spawn_mock_pub_server(routes).await;

        let root = make_temp_dir("corrupt");
        let base_dir = root.join("mirror");
        let buf_dir = root.join("buffer");
        std::fs::create_dir_all(&base_dir).unwrap();
        std::fs::create_dir_all(&buf_dir).unwrap();

        let state_path = buf_dir.join("state.json");
        save_state_atomic(
            &state_path,
            &DartSyncState {
                version: STATE_VERSION,
                last_sync_unix: saved_watermark,
                last_full_sync_unix: saved_watermark,
            },
        )
        .unwrap();

        let dart = Dart {
            base: base_url.clone(),
            api_base: base_url,
            debug: false,
            state_file: Some(state_path.to_string_lossy().into_owned()),
            compact_cache_file: None,
            full_sync_interval_days: 7,
            incremental_overlap_secs: 3600,
            max_incremental_pages: 10,
            force_full: false,
            max_checksum_mismatch_skips: 0,
            partial_snapshot: Arc::new(AtomicBool::new(false)),
            pending_state: Arc::new(Mutex::new(None)),
            pending_compact: Arc::new(Mutex::new(None)),
            delete_prefixes: Arc::new(Mutex::new(Vec::new())),
        };

        let source = ChecksumPipe::new(ByteStreamPipe::new(
            dart,
            buf_dir.to_string_lossy().into_owned(),
            false,
        ));
        let target = FileBackend::new(base_dir.to_string_lossy().into_owned());
        let transfer = SimpleDiffTransfer::new(
            source,
            target,
            SimpleDiffTransferConfig {
                progress: false,
                concurrent_transfer: 2,
                no_delete: false,
                dry_run: false,
                snapshot_config: SnapshotConfig {
                    concurrent_resolve: 4,
                },
                print_plan: 10,
                force_all: false,
            },
        );

        let err = transfer.transfer().await.unwrap_err();
        assert!(matches!(
            err,
            Error::TransferError {
                operation: "update",
                failed: 1,
                attempted: 1,
            }
        ));
        assert!(
            !base_dir
                .join("packages/corrupt_pkg/versions/1.0.0.tar.gz")
                .exists()
        );

        let state_after: DartSyncState =
            serde_json::from_str(&std::fs::read_to_string(&state_path).unwrap()).unwrap();
        assert_eq!(state_after.last_sync_unix, saved_watermark);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn compact_diff_adds_unseen_packages_and_prunes_removed_packages() {
        let now = Utc::now();
        let old_ts = (now - chrono::Duration::hours(24)).to_rfc3339();
        let saved_watermark = (now - chrono::Duration::hours(2)).timestamp();
        let saved_full = (now - chrono::Duration::days(1)).timestamp();

        let added_tar = b"brand-new-added-via-compact-diff";
        let added_sha = sha256_hex(added_tar);
        let stale_tar = b"existing-stale-tar";
        let stale_sha = sha256_hex(stale_tar);

        let compact_json = serde_json::json!({
            "packages": ["kept_pkg", "new_beyond_page", "stale_pkg"],
            "nextUrl": null
        })
        .to_string();

        let mut routes = HashMap::new();
        routes.insert(
            "/api/packages?compact=1".to_string(),
            (
                200,
                gzip_bytes(compact_json.as_bytes()),
                Some("gzip".to_string()),
            ),
        );
        // Page 1 only has stale_pkg (already older than cutoff), so pagination stops immediately
        // without seeing `new_beyond_page`; compact diff must still fetch `new_beyond_page` and
        // delete `removed_pkg`!
        routes.insert(
            "/api/packages".to_string(),
            (
                200,
                serde_json::json!({
                    "packages": [{"name": "stale_pkg"}],
                    "next_url": "/api/packages?page=2"
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/packages/stale_pkg".to_string(),
            (
                200,
                serde_json::json!({
                    "name": "stale_pkg",
                    "versions": [{
                        "version": "1.0.0",
                        "archive_url": "https://pub.dev/api/archives/stale_pkg-1.0.0.tar.gz",
                        "archive_sha256": stale_sha,
                        "published": old_ts
                    }]
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/packages/new_beyond_page".to_string(),
            (
                200,
                serde_json::json!({
                    "name": "new_beyond_page",
                    "versions": [{
                        "version": "0.1.0",
                        "archive_url": "https://pub.dev/api/archives/new_beyond_page-0.1.0.tar.gz",
                        "archive_sha256": added_sha,
                        "published": old_ts
                    }]
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/archives/new_beyond_page-0.1.0.tar.gz".to_string(),
            (200, added_tar.to_vec(), None),
        );

        let (base_url, hits) = spawn_mock_pub_server(routes).await;

        let root = make_temp_dir("compact-diff");
        let base_dir = root.join("mirror");
        let buf_dir = root.join("buffer");
        std::fs::create_dir_all(base_dir.join("packages/stale_pkg/versions")).unwrap();
        std::fs::create_dir_all(base_dir.join("packages/kept_pkg/versions")).unwrap();
        std::fs::create_dir_all(base_dir.join("packages/removed_pkg/versions")).unwrap();
        std::fs::create_dir_all(&buf_dir).unwrap();
        std::fs::write(
            base_dir.join("packages/stale_pkg/versions/1.0.0.tar.gz"),
            stale_tar,
        )
        .unwrap();
        std::fs::write(
            base_dir.join("packages/kept_pkg/versions/1.0.0.tar.gz"),
            b"must-survive",
        )
        .unwrap();
        std::fs::write(
            base_dir.join("packages/removed_pkg/versions/0.5.0.tar.gz"),
            b"must-be-deleted",
        )
        .unwrap();

        let state_path = buf_dir.join("state.json");
        let compact_path = buf_dir.join("compact.json");
        save_state_atomic(
            &state_path,
            &DartSyncState {
                version: STATE_VERSION,
                last_sync_unix: saved_watermark,
                last_full_sync_unix: saved_full,
            },
        )
        .unwrap();
        save_compact_cache_atomic(
            &compact_path,
            &[
                "kept_pkg".to_string(),
                "removed_pkg".to_string(),
                "stale_pkg".to_string(),
            ],
        )
        .unwrap();

        let dart = Dart {
            base: base_url.clone(),
            api_base: base_url,
            debug: false,
            state_file: Some(state_path.to_string_lossy().into_owned()),
            compact_cache_file: None,
            full_sync_interval_days: 30,
            incremental_overlap_secs: 3600,
            max_incremental_pages: 10,
            force_full: false,
            max_checksum_mismatch_skips: 0,
            partial_snapshot: Arc::new(AtomicBool::new(false)),
            pending_state: Arc::new(Mutex::new(None)),
            pending_compact: Arc::new(Mutex::new(None)),
            delete_prefixes: Arc::new(Mutex::new(Vec::new())),
        };

        let source = ChecksumPipe::new(ByteStreamPipe::new(
            dart,
            buf_dir.to_string_lossy().into_owned(),
            false,
        ));
        let target = FileBackend::new(base_dir.to_string_lossy().into_owned());
        let transfer = SimpleDiffTransfer::new(
            source,
            target,
            SimpleDiffTransferConfig {
                progress: false,
                concurrent_transfer: 2,
                no_delete: false,
                dry_run: false,
                snapshot_config: SnapshotConfig {
                    concurrent_resolve: 4,
                },
                print_plan: 10,
                force_all: false,
            },
        );

        transfer.transfer().await.unwrap();

        assert_eq!(
            std::fs::read(base_dir.join("packages/new_beyond_page/versions/0.1.0.tar.gz")).unwrap(),
            added_tar
        );
        assert!(
            base_dir
                .join("packages/kept_pkg/versions/1.0.0.tar.gz")
                .exists()
        );
        assert!(
            !base_dir
                .join("packages/removed_pkg/versions/0.5.0.tar.gz")
                .exists()
        );
        assert!(
            !base_dir.join("packages/removed_pkg").exists(),
            "empty directory of removed package should be pruned"
        );
        assert!(!hits.lock().unwrap().iter().any(|h| h.contains("page=2")));

        let updated_compact: CompactPackageCache =
            serde_json::from_str(&std::fs::read_to_string(&compact_path).unwrap()).unwrap();
        assert_eq!(
            updated_compact.packages,
            vec![
                "kept_pkg".to_string(),
                "new_beyond_page".to_string(),
                "stale_pkg".to_string()
            ]
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn compact_diff_safety_guard_blocks_suspicious_massive_drop() {
        let prev: BTreeSet<String> = (0..10_000).map(|i| format!("pkg_{i}")).collect();
        let small_drop: BTreeSet<String> = (10..10_000).map(|i| format!("pkg_{i}")).collect();
        let massive_drop: BTreeSet<String> = (2_000..10_000).map(|i| format!("pkg_{i}")).collect();
        assert!(is_safe_compact_diff(&prev, &small_drop));
        assert!(!is_safe_compact_diff(&prev, &massive_drop));
        assert!(!is_safe_compact_diff(&prev, &BTreeSet::new()));
    }

    #[test]
    fn archive_skip_policy_is_scoped_and_configurable() {
        let dart = Dart::from_iter(["dart-pub"]);
        assert_eq!(dart.max_skipped_checksum_mismatches(), 5);
        assert!(dart.allow_missing_on_get("packages/example/versions/1.0.0.tar.gz"));
        assert!(!dart.allow_missing_on_get("packages/example/mirror_clone_list.html"));
        assert!(!dart.allow_missing_on_get("api/packages/example"));
        let strict = Dart::from_iter(["dart-pub", "--max-checksum-mismatch-skips", "0"]);
        assert_eq!(strict.max_skipped_checksum_mismatches(), 0);
    }

    #[tokio::test]
    async fn confirmed_upstream_checksum_mismatch_is_skipped_and_advances_state() {
        let now = Utc::now();
        let recent_ts = (now - chrono::Duration::minutes(5)).to_rfc3339();
        let saved_watermark = (now - chrono::Duration::hours(2)).timestamp();

        let good_tar = b"good-package-archive-bytes";
        let good_sha = sha256_hex(good_tar);
        let expected_race_sha = sha256_hex(b"race-canary-A");

        let compact_json = serde_json::json!({
            "packages": ["good_pkg", "race_canary_pkg"],
            "nextUrl": null
        })
        .to_string();

        let mut routes = HashMap::new();
        routes.insert(
            "/api/packages?compact=1".to_string(),
            (
                200,
                gzip_bytes(compact_json.as_bytes()),
                Some("gzip".into()),
            ),
        );
        routes.insert(
            "/api/packages".to_string(),
            (
                200,
                serde_json::json!({
                    "packages": [{"name": "good_pkg"}, {"name": "race_canary_pkg"}],
                    "next_url": null
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/packages/good_pkg".to_string(),
            (
                200,
                serde_json::json!({
                    "name": "good_pkg",
                    "versions": [{
                        "version": "1.0.0",
                        "archive_url": "https://pub.dev/api/archives/good_pkg-1.0.0.tar.gz",
                        "archive_sha256": good_sha,
                        "published": recent_ts
                    }]
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/packages/race_canary_pkg".to_string(),
            (
                200,
                serde_json::json!({
                    "name": "race_canary_pkg",
                    "versions": [{
                        "version": "0.0.1",
                        "archive_url": "https://pub.dev/api/archives/race_canary_pkg-0.0.1.tar.gz",
                        "archive_sha256": expected_race_sha,
                        "published": recent_ts
                    }]
                })
                .to_string()
                .into_bytes(),
                None,
            ),
        );
        routes.insert(
            "/api/archives/good_pkg-1.0.0.tar.gz".to_string(),
            (200, good_tar.to_vec(), None),
        );
        routes.insert(
            "/api/archives/race_canary_pkg-0.0.1.tar.gz".to_string(),
            (200, b"race-canary-B".to_vec(), None),
        );

        let (base_url, hits) = spawn_mock_pub_server(routes).await;

        let root = make_temp_dir("race-skip");
        let base_dir = root.join("mirror");
        let buf_dir = root.join("buffer");
        std::fs::create_dir_all(&base_dir).unwrap();
        std::fs::create_dir_all(&buf_dir).unwrap();

        let state_path = buf_dir.join("state.json");
        save_state_atomic(
            &state_path,
            &DartSyncState {
                version: STATE_VERSION,
                last_sync_unix: saved_watermark,
                last_full_sync_unix: saved_watermark,
            },
        )
        .unwrap();

        let dart = Dart {
            base: base_url.clone(),
            api_base: base_url,
            debug: false,
            state_file: Some(state_path.to_string_lossy().into_owned()),
            compact_cache_file: None,
            full_sync_interval_days: 30,
            incremental_overlap_secs: 3600,
            max_incremental_pages: 10,
            force_full: false,
            max_checksum_mismatch_skips: 5,
            partial_snapshot: Arc::new(AtomicBool::new(false)),
            pending_state: Arc::new(Mutex::new(None)),
            pending_compact: Arc::new(Mutex::new(None)),
            delete_prefixes: Arc::new(Mutex::new(Vec::new())),
        };

        let source = ChecksumPipe::new(ByteStreamPipe::new(
            dart,
            buf_dir.to_string_lossy().into_owned(),
            false,
        ));
        let target = FileBackend::new(base_dir.to_string_lossy().into_owned());
        let transfer = SimpleDiffTransfer::new(
            source,
            target,
            SimpleDiffTransferConfig {
                progress: false,
                concurrent_transfer: 2,
                no_delete: false,
                dry_run: false,
                snapshot_config: SnapshotConfig {
                    concurrent_resolve: 4,
                },
                print_plan: 10,
                force_all: false,
            },
        );

        transfer.transfer().await.unwrap();

        assert_eq!(
            std::fs::read(base_dir.join("packages/good_pkg/versions/1.0.0.tar.gz")).unwrap(),
            good_tar
        );
        assert!(
            !base_dir
                .join("packages/race_canary_pkg/versions/0.0.1.tar.gz")
                .exists(),
            "mismatched archive must never be written to mirror target"
        );
        let race_hits = hits
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.as_str() == "/api/archives/race_canary_pkg-0.0.1.tar.gz")
            .count();
        assert_eq!(
            race_hits, 2,
            "mismatched archive should be re-fetched once to confirm deterministic upstream discrepancy"
        );

        let state_after: DartSyncState =
            serde_json::from_str(&std::fs::read_to_string(&state_path).unwrap()).unwrap();
        assert!(state_after.last_sync_unix > saved_watermark);
        assert!(buf_dir.join("compact.json").exists());

        let _ = std::fs::remove_dir_all(&root);
    }
}
