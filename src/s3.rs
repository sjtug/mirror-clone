//! S3 backend
//!
//! S3 backend is a target storage, which enables taking snapshot of an S3
//! storage, and uploading objects to it. For snapshot, this storage by default
//! only has size and path. We could enable modify time and other metadata
//! in snapshot later. This storage only accepts `ByteStream`.
//!
//! This backend has only been tested with SJTU S3 service, which is
//! (possibly) set up with Ceph. Unlike official S3 protocol, SJTU
//! S3 service supports special characters in key. For example, if
//! we put `go@1.10-1.10.8.catalina.bottle.2.tar.gz` into SJTU S3,
//! the `@` character won't be ignored. You may access it either at
//! `go@...` or `go%40...` on HTTP.
//!
//! This backend will automatically add a MIME type for object, based on
//! suffix.

use std::{collections::HashMap, future::Future, sync::atomic::AtomicU64, time::Duration};

use crate::common::{Mission, SnapshotConfig, SnapshotPath};
use crate::error::{Error, Result};
use crate::metadata::SnapshotMeta;
use crate::stream_pipe::ByteStream;
use crate::traits::{Key, SnapshotStorage, TargetStorage};

use async_trait::async_trait;
use aws_sdk_s3::{
    Client as S3Client,
    config::{Region, RequestChecksumCalculation, retry::RetryConfig, timeout::TimeoutConfig},
    error::SdkError,
    operation::head_object::HeadObjectError,
    primitives::ByteStream as S3ByteStream,
};
use futures_util::{StreamExt, stream};
use slog::{Logger, debug, info, warn};

#[derive(Debug)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub prefix_hint_mode: Option<String>,
    pub scan_metadata: bool,
    pub max_keys: u64,
}

impl S3Config {
    pub fn new_jcloud(prefix: String, scan_metadata: bool) -> Self {
        Self {
            endpoint: "https://s3.jcloud.sjtu.edu.cn".to_string(),
            bucket: "899a892efef34b1b944a19981040f55b-oss01".to_string(),
            prefix,
            max_keys: 1000,
            prefix_hint_mode: None,
            scan_metadata,
        }
    }
}

pub struct S3Backend {
    config: S3Config,
    client: S3Client,
}

impl S3Backend {
    pub async fn new(config: S3Config) -> Self {
        let sdk_config = aws_config::from_env().load().await;
        let s3_config = aws_sdk_s3::config::Builder::from(&sdk_config)
            .region(Region::new("jCloud S3"))
            .endpoint_url(config.endpoint.clone())
            .force_path_style(true)
            // Avoid AWS-chunked trailers unsupported by jCloud S3.
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            // S3Backend handles retries explicitly (retry_s3 / put_object loop);
            // disable SDK-level retries to prevent 3x nested amplification and
            // shared retry-token-bucket exhaustion across concurrent uploads.
            .retry_config(RetryConfig::disabled())
            .timeout_config(s3_timeout_config())
            .build();
        let client = S3Client::from_conf(s3_config);
        Self { config, client }
    }

    pub fn gen_metadata(&self) -> HashMap<String, String> {
        let mut map = HashMap::new();
        map.insert("clone-backend".to_string(), "s3-v1".to_string());
        map
    }

    /// List objects directly under one directory and return its child directories.
    /// Child prefixes are formatted as `/channel/platform/`, matching the shard
    /// format used by the regular parallel listing path.
    async fn list_directory(
        &self,
        additional_prefix: &str,
        max_keys: i32,
        logger: &Logger,
    ) -> Result<(Vec<SnapshotMeta>, Vec<String>)> {
        let prefix_base = format!("{}/", self.config.prefix);
        let prefix = format!("{}{}", self.config.prefix, additional_prefix);
        let mut objects = vec![];
        let mut children = vec![];
        let mut continuation_token: Option<String> = None;

        loop {
            let token_for_page = continuation_token.take();
            let resp = retry_s3("list objects (delimiter)", logger, || {
                let mut req = self
                    .client
                    .list_objects_v2()
                    .bucket(self.config.bucket.clone())
                    .prefix(prefix.clone())
                    .delimiter('/')
                    .max_keys(max_keys);
                if let Some(token) = &token_for_page {
                    req = req.continuation_token(token.clone());
                }
                async move { req.send().await }
            })
            .await?;

            for item in resp.contents() {
                if let Some(key) = item.key()
                    && let Some(key) = key.strip_prefix(&prefix_base)
                {
                    objects.push(SnapshotMeta {
                        key: key.to_string(),
                        size: item.size().and_then(|size| u64::try_from(size).ok()),
                        md5: parse_single_part_md5_etag(item.e_tag()),
                        ..Default::default()
                    });
                }
            }
            for common_prefix in resp.common_prefixes() {
                if let Some(prefix) = common_prefix.prefix()
                    && let Some(prefix) = prefix.strip_prefix(&self.config.prefix)
                {
                    children.push(prefix.to_string());
                }
            }

            if let Some(token) = resp.next_continuation_token() {
                continuation_token = Some(token.to_string());
            } else {
                break;
            }
        }

        Ok((objects, children))
    }

    /// Discover Conda's `<channel>/<platform>/` directory layout. Objects directly
    /// under the root or a channel are collected during delimiter discovery; each
    /// platform is split into independent file-name-prefix listing shards.
    async fn list_conda_shards(
        &self,
        max_keys: i32,
        logger: &Logger,
    ) -> Result<(Vec<SnapshotMeta>, Vec<String>)> {
        let (mut objects, channels) = self.list_directory("/", max_keys, logger).await?;
        let mut futures = stream::iter(channels)
            .map(|channel| async move { self.list_directory(&channel, max_keys, logger).await })
            .buffer_unordered(256);
        let mut platform_shards = vec![];

        while let Some(result) = futures.next().await {
            let (mut direct_objects, mut channel_platforms) = result?;
            objects.append(&mut direct_objects);
            platform_shards.append(&mut channel_platforms);
        }

        // Package files within a platform directory are flat and use ASCII file
        // names. Split once more by the first file-name byte so a large directory
        // such as conda-forge/linux-64 does not remain a million-key sequential
        // shard. Include every printable ASCII byte except '/', rather than only
        // currently valid Conda package-name characters, to preserve legacy files.
        let mut shards = Vec::with_capacity(platform_shards.len() * 94);
        for platform in platform_shards {
            for byte in b' '..=b'~' {
                if byte != b'/' {
                    shards.push(format!("{}{}", platform, char::from(byte)));
                }
            }
        }

        Ok((objects, shards))
    }
}

const S3_MAX_ATTEMPTS: usize = 5;
const S3_BASE_BACKOFF_MS: u64 = 500;
const S3_MAX_BACKOFF_MS: u64 = 10_000;
const S3_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const S3_READ_TIMEOUT: Duration = Duration::from_secs(60);
const S3_METADATA_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(90);
const S3_PUT_MIN_ATTEMPT_TIMEOUT_SECS: u64 = 300;
const S3_PUT_MIN_THROUGHPUT_BYTES_PER_SEC: u64 = 256 * 1024;

/// Build explicit client-level socket timeouts so stalled/half-open jCloud S3
/// connections abort and feed into `retry_s3` instead of hanging indefinitely.
/// `put_object` explicitly disables `read_timeout` via `s3_put_timeout_config()`
/// and applies `put_attempt_timeout(length)` so multi-GiB uploads are not cut off
/// by the 60s response-header timeout.
fn s3_timeout_config() -> TimeoutConfig {
    TimeoutConfig::builder()
        .connect_timeout(S3_CONNECT_TIMEOUT)
        .read_timeout(S3_READ_TIMEOUT)
        .build()
}

/// Disable the client-level HTTP read timeout for `put_object`.
///
/// In `aws-smithy-http-client`, `read_timeout` bounds the entire request send
/// plus wait for the first response byte, which prematurely aborts large
/// single-part `PutObject` uploads taking longer than `S3_READ_TIMEOUT`.
fn s3_put_timeout_config() -> TimeoutConfig {
    TimeoutConfig::builder()
        .connect_timeout(S3_CONNECT_TIMEOUT)
        .disable_read_timeout()
        .build()
}

fn put_attempt_timeout(length: u64) -> Duration {
    let scaled_secs = length / S3_PUT_MIN_THROUGHPUT_BYTES_PER_SEC;
    Duration::from_secs(scaled_secs.max(S3_PUT_MIN_ATTEMPT_TIMEOUT_SECS))
}

fn s3_error(action: &str, error: impl std::fmt::Debug) -> Error {
    Error::StorageError(format!("S3 {} error: {:?}", action, error))
}

/// Extract a lowercase 32-hex MD5 from a single-part S3 ETag (ignoring quoted
/// multipart ETags such as `"<hex>-2"`).
fn parse_single_part_md5_etag(etag: Option<&str>) -> Option<String> {
    let raw = etag?.trim().trim_matches('"');
    if raw.len() == 32 && raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(raw.to_ascii_lowercase())
    } else {
        None
    }
}

fn is_retryable_s3_status(status: u16) -> bool {
    matches!(status, 423 | 429 | 500 | 502 | 503 | 504)
}

fn is_retryable_s3_error<E>(err: &SdkError<E>) -> bool {
    match err {
        SdkError::DispatchFailure(_) | SdkError::TimeoutError(_) => true,
        SdkError::ServiceError(ctx) => is_retryable_s3_status(ctx.raw().status().as_u16()),
        SdkError::ResponseError(ctx) => is_retryable_s3_status(ctx.raw().status().as_u16()),
        _ => false,
    }
}

fn is_head_object_not_found(err: &SdkError<HeadObjectError>) -> bool {
    matches!(
        err,
        SdkError::ServiceError(ctx)
            if ctx.err().is_not_found() || ctx.raw().status().as_u16() == 404
    )
}

fn retry_backoff(attempt: usize) -> Duration {
    let shift = attempt.saturating_sub(1).min(6) as u32;
    let base = S3_BASE_BACKOFF_MS.saturating_mul(1u64 << shift);
    let jitter = rand::random::<u64>() % 250;
    Duration::from_millis(base.min(S3_MAX_BACKOFF_MS).saturating_add(jitter))
}

async fn retry_s3<T, E, F, Fut>(action: &str, logger: &Logger, op: F) -> Result<T>
where
    E: std::fmt::Debug,
    F: FnMut() -> Fut,
    Fut: Future<Output = std::result::Result<T, SdkError<E>>>,
{
    retry_s3_with_timeout(action, logger, S3_METADATA_ATTEMPT_TIMEOUT, op).await
}

async fn retry_s3_with_timeout<T, E, F, Fut>(
    action: &str,
    logger: &Logger,
    attempt_timeout: Duration,
    mut op: F,
) -> Result<T>
where
    E: std::fmt::Debug,
    F: FnMut() -> Fut,
    Fut: Future<Output = std::result::Result<T, SdkError<E>>>,
{
    for attempt in 1..=S3_MAX_ATTEMPTS {
        match tokio::time::timeout(attempt_timeout, op()).await {
            Ok(Ok(resp)) => return Ok(resp),
            Ok(Err(err)) if attempt < S3_MAX_ATTEMPTS && is_retryable_s3_error(&err) => {
                let delay = retry_backoff(attempt);
                warn!(
                    logger,
                    "transient S3 {} failure (attempt {}/{}); retrying in {}ms: {:?}",
                    action,
                    attempt,
                    S3_MAX_ATTEMPTS,
                    delay.as_millis(),
                    err
                );
                tokio::time::sleep(delay).await;
            }
            Ok(Err(err)) => return Err(s3_error(action, err)),
            Err(_) if attempt < S3_MAX_ATTEMPTS => {
                let delay = retry_backoff(attempt);
                warn!(
                    logger,
                    "S3 {} attempt timed out after {:?} (attempt {}/{}); retrying in {}ms",
                    action,
                    attempt_timeout,
                    attempt,
                    S3_MAX_ATTEMPTS,
                    delay.as_millis()
                );
                tokio::time::sleep(delay).await;
            }
            Err(_) => {
                return Err(s3_error(
                    action,
                    format!("timed out after {:?}", attempt_timeout),
                ));
            }
        }
    }
    unreachable!("retry loop always returns on final attempt")
}

#[async_trait]
impl SnapshotStorage<SnapshotMeta> for S3Backend {
    async fn snapshot(
        &mut self,
        mission: Mission,
        _config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotMeta>> {
        let logger = mission.logger;
        let progress = mission.progress;

        info!(logger, "fetching data from S3 storage...");

        let s3_prefix_base = format!("{}/", self.config.prefix);
        let total_size = std::sync::Arc::new(AtomicU64::new(0));
        let max_keys = i32::try_from(self.config.max_keys)
            .map_err(|_| Error::ConfigureError("s3 max keys does not fit i32".to_string()))?;

        let (mut snapshots, prefix) = match self.config.prefix_hint_mode.as_deref() {
            Some("pypi") => {
                let mut prefix = vec![];
                for i in 0..256 {
                    prefix.push(format!("/{:02x}", i));
                }
                (vec![], prefix)
            }
            // Conda mirrors are laid out as <prefix>/<channel>/<platform>/...
            // (e.g. anaconda/cloud/conda-forge/noarch). Listing the whole prefix
            // in one request stream is sequential and takes tens of minutes for
            // millions of objects. Discover those directories using delimiter
            // listings, then scan the independent platform shards in parallel.
            Some("conda") => {
                let (objects, shards) = self.list_conda_shards(max_keys, &logger).await?;
                if objects.is_empty() && shards.is_empty() {
                    warn!(
                        logger,
                        "conda prefix hint found no objects or directories; falling back to single-prefix listing"
                    );
                    (vec![], vec!["".to_string()])
                } else {
                    (objects, shards)
                }
            }
            Some("crates") => {
                let mut prefix = Vec::with_capacity(64);
                for ch in ('0'..='9')
                    .chain('A'..='Z')
                    .chain('a'..='z')
                    .chain(['_', '-'])
                {
                    prefix.push(format!("/{ch}"));
                }
                (vec![], prefix)
            }
            None => (vec![], vec!["".to_string()]),
            Some(other) => {
                return Err(Error::ConfigureError(format!(
                    "unsupported prefix hint mode {}",
                    other
                )));
            }
        };

        for snapshot in &snapshots {
            if let Some(size) = snapshot.size {
                total_size.fetch_add(size, std::sync::atomic::Ordering::SeqCst);
            }
        }

        // PyPI's 256 hash-prefix shards are intentionally scanned at full fan-out.
        // Conda creates several thousand channel/platform/file-prefix shards; cap
        // those at 64 to avoid tripping jCloud's response-throughput guard.
        let listing_concurrency = match self.config.prefix_hint_mode.as_deref() {
            Some("conda") | Some("crates") => 64,
            _ => 256,
        };

        // List bucket
        let mut futures = stream::iter(prefix)
            .map(|additional_prefix| {
                let bucket = self.config.bucket.clone();
                let prefix = Some(format!("{}{}", self.config.prefix, additional_prefix));
                let client = self.client.clone();
                let total_size = total_size.clone();
                let progress = progress.clone();
                let logger = logger.clone();
                let s3_prefix_base = s3_prefix_base.clone();

                async move {
                    let mut snapshot = vec![];
                    let mut continuation_token: Option<String> = None;

                    loop {
                        let token_for_page = continuation_token.take();
                        let resp = retry_s3("list objects", &logger, || {
                            let mut req = client
                                .list_objects_v2()
                                .bucket(bucket.clone())
                                .max_keys(max_keys);
                            if let Some(prefix) = &prefix {
                                req = req.prefix(prefix);
                            }
                            if let Some(token) = &token_for_page {
                                req = req.continuation_token(token.clone());
                            }
                            async move { req.send().await }
                        })
                        .await?;

                        let mut first_key = true;

                        for item in resp.contents() {
                            if let Some(size) = item.size()
                                && size >= 0
                            {
                                total_size
                                    .fetch_add(size as u64, std::sync::atomic::Ordering::SeqCst);
                            }
                            if let Some(key) = item.key() {
                                if key.starts_with(&s3_prefix_base) {
                                    let key = key[s3_prefix_base.len()..].to_string();
                                    // let key = crate::utils::rewrite_url_string(&gen_map, &key);
                                    if first_key {
                                        first_key = false;
                                        progress.set_message(&key);
                                    }
                                    snapshot.push(SnapshotMeta {
                                        key,
                                        size: item.size().and_then(|x| u64::try_from(x).ok()),
                                        md5: parse_single_part_md5_etag(item.e_tag()),
                                        ..Default::default()
                                    });
                                } else {
                                    warn!(logger, "prefix not match {}", key);
                                }
                            }
                        }

                        if let Some(next_continuation_token) = resp.next_continuation_token() {
                            continuation_token = Some(next_continuation_token.to_string());
                        } else {
                            break;
                        }
                    }
                    Ok::<_, Error>(snapshot)
                }
            })
            .buffer_unordered(listing_concurrency);

        while let Some(snapshot) = futures.next().await {
            snapshots.append(&mut snapshot?);
        }

        // Get metadata
        let snapshots = if self.config.scan_metadata {
            let mut futures = stream::iter(snapshots)
                .map(|snapshot| {
                    let bucket = self.config.bucket.clone();
                    let client = self.client.clone();
                    let progress = progress.clone();
                    let prefix = self.config.prefix.clone();
                    let logger = logger.clone();

                    async move {
                        progress.set_message(&snapshot.key);
                        let key = format!("{}/{}", prefix, snapshot.key);
                        let resp = retry_s3("head object", &logger, || {
                            let req = client.head_object().bucket(bucket.clone()).key(key.clone());
                            async move { req.send().await }
                        })
                        .await?;
                        let last_modified = resp
                            .metadata()
                            .and_then(|metadata| metadata.get("clone-last-modified"))
                            .and_then(|x| x.parse::<u64>().ok());
                        Ok::<_, Error>(SnapshotMeta {
                            last_modified,
                            ..snapshot
                        })
                    }
                })
                .buffer_unordered(64);

            let mut snapshots = vec![];

            while let Some(snapshot) = futures.next().await {
                snapshots.push(snapshot?);
            }

            snapshots
        } else {
            snapshots
        };

        progress.finish_with_message("done");

        let total_size = total_size.load(std::sync::atomic::Ordering::SeqCst);
        info!(
            logger,
            "total size: {}B or {}G",
            total_size,
            total_size as f64 / 1000.0 / 1000.0 / 1000.0
        );

        Ok(snapshots)
    }

    async fn snapshot_keys(
        &mut self,
        keys: &[String],
        mission: Mission,
        config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotMeta>> {
        let logger = mission.logger;
        let progress = mission.progress;

        let mut unique_keys: Vec<String> = keys.to_vec();
        unique_keys.sort();
        unique_keys.dedup();

        if unique_keys.is_empty() {
            progress.finish_with_message("done");
            return Ok(Vec::new());
        }

        info!(
            logger,
            "checking {} S3 target keys via HeadObject...",
            unique_keys.len()
        );

        let prefix = &self.config.prefix;
        let scan_metadata = self.config.scan_metadata;
        let concurrency = config.concurrent_resolve.clamp(1, 64);

        let mut futures = stream::iter(unique_keys)
            .map(|rel_key| {
                let bucket = self.config.bucket.clone();
                let client = self.client.clone();
                let progress = progress.clone();
                let logger = logger.clone();
                async move {
                    progress.set_message(&rel_key);
                    // Match put_object/delete_object exactly, including any trailing slash.
                    let s3_key = format!("{prefix}/{rel_key}");
                    let resp = retry_s3("head object (incremental)", &logger, || {
                        let req = client
                            .head_object()
                            .bucket(bucket.clone())
                            .key(s3_key.clone());
                        async move {
                            match req.send().await {
                                Ok(out) => Ok(Some(out)),
                                Err(err) if is_head_object_not_found(&err) => Ok(None),
                                Err(err) => Err(err),
                            }
                        }
                    })
                    .await?;
                    Ok::<_, Error>(resp.map(|out| {
                        let last_modified = if scan_metadata {
                            out.metadata()
                                .and_then(|metadata| metadata.get("clone-last-modified"))
                                .and_then(|x| x.parse::<u64>().ok())
                        } else {
                            None
                        };
                        SnapshotMeta {
                            key: rel_key,
                            size: out.content_length().and_then(|x| u64::try_from(x).ok()),
                            md5: parse_single_part_md5_etag(out.e_tag()),
                            last_modified,
                            ..Default::default()
                        }
                    }))
                }
            })
            .buffer_unordered(concurrency);

        let mut snapshots = Vec::new();
        while let Some(item) = futures.next().await {
            if let Some(meta) = item? {
                snapshots.push(meta);
            }
        }
        progress.finish_with_message("done");
        Ok(snapshots)
    }

    async fn snapshot_prefixes(
        &mut self,
        prefixes: &[String],
        mission: Mission,
        config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotMeta>> {
        let logger = mission.logger;
        let progress = mission.progress;

        let mut s3_prefixes: Vec<String> = prefixes
            .iter()
            .filter(|p| !p.is_empty())
            .map(|p| format!("{}/{}", self.config.prefix, p))
            .collect();
        s3_prefixes.sort();
        s3_prefixes.dedup();

        info!(
            logger,
            "scanning {} S3 deletion prefixes...",
            s3_prefixes.len()
        );

        let s3_prefix_base = format!("{}/", self.config.prefix);
        let max_keys = i32::try_from(self.config.max_keys).unwrap_or(1000);
        let concurrency = config.concurrent_resolve.clamp(1, 64);

        let mut futures = stream::iter(s3_prefixes)
            .map(|prefix| {
                let bucket = self.config.bucket.clone();
                let client = self.client.clone();
                let progress = progress.clone();
                let s3_prefix_base = s3_prefix_base.clone();
                let logger = logger.clone();
                async move {
                    let mut found = Vec::new();
                    let mut continuation_token: Option<String> = None;
                    loop {
                        let token_for_page = continuation_token.take();
                        let resp = retry_s3("list objects (prefix)", &logger, || {
                            let mut req = client
                                .list_objects_v2()
                                .bucket(bucket.clone())
                                .prefix(prefix.clone())
                                .max_keys(max_keys);
                            if let Some(token) = &token_for_page {
                                req = req.continuation_token(token.clone());
                            }
                            async move { req.send().await }
                        })
                        .await?;
                        for item in resp.contents() {
                            if let Some(full_key) = item.key()
                                && let Some(rel_key) = full_key.strip_prefix(&s3_prefix_base)
                            {
                                progress.set_message(rel_key);
                                found.push(SnapshotMeta {
                                    key: rel_key.to_string(),
                                    size: item.size().and_then(|x| u64::try_from(x).ok()),
                                    md5: parse_single_part_md5_etag(item.e_tag()),
                                    ..Default::default()
                                });
                            }
                        }
                        if let Some(token) = resp.next_continuation_token() {
                            continuation_token = Some(token.to_string());
                        } else {
                            break;
                        }
                    }
                    Ok::<_, Error>(found)
                }
            })
            .buffer_unordered(concurrency);

        let mut snapshots = Vec::new();
        while let Some(batch) = futures.next().await {
            snapshots.extend(batch?);
        }
        progress.finish_with_message("done");
        Ok(snapshots)
    }

    fn info(&self) -> String {
        format!("s3 (meta), {:?}", self.config)
    }
}

#[async_trait]
impl SnapshotStorage<SnapshotPath> for S3Backend {
    async fn snapshot(
        &mut self,
        mission: Mission,
        config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotPath>> {
        Ok(
            <Self as SnapshotStorage<SnapshotMeta>>::snapshot(self, mission, config)
                .await?
                .into_iter()
                .map(|x| SnapshotPath::new(x.key))
                .collect(),
        )
    }

    async fn snapshot_keys(
        &mut self,
        keys: &[String],
        mission: Mission,
        config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotPath>> {
        Ok(
            <Self as SnapshotStorage<SnapshotMeta>>::snapshot_keys(self, keys, mission, config)
                .await?
                .into_iter()
                .map(|x| SnapshotPath::new(x.key))
                .collect(),
        )
    }

    async fn snapshot_prefixes(
        &mut self,
        prefixes: &[String],
        mission: Mission,
        config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotPath>> {
        Ok(<Self as SnapshotStorage<SnapshotMeta>>::snapshot_prefixes(
            self, prefixes, mission, config,
        )
        .await?
        .into_iter()
        .map(|x| SnapshotPath::new(x.key))
        .collect())
    }

    fn info(&self) -> String {
        format!("s3 (path), {:?}", self.config)
    }
}
pub trait S3Metadata {
    fn s3_meta(&self) -> HashMap<String, String>;
}

impl S3Metadata for SnapshotPath {
    fn s3_meta(&self) -> HashMap<String, String> {
        HashMap::new()
    }
}

impl S3Metadata for SnapshotMeta {
    fn s3_meta(&self) -> HashMap<String, String> {
        let mut map = HashMap::new();
        if let Some(checksum_method) = &self.checksum_method {
            map.insert(
                "clone-checksum-method".to_string(),
                checksum_method.to_string(),
            );
        }
        if let Some(checksum) = &self.checksum {
            map.insert("clone-checksum".to_string(), checksum.to_string());
        }
        map
    }
}

fn get_mime(key: &str) -> Option<String> {
    // TODO: add more types from https://github.com/nginx/nginx/blob/master/conf/mime.types
    // TODO: the correct way is to mirror content-type from remote as-is, or to read MIME type
    if key.ends_with(".htm") || key.ends_with(".html") || key.ends_with(".shtml") {
        Some("text/html; charset=utf-8".to_string())
    } else {
        None
    }
}

#[async_trait]
impl<Snapshot> TargetStorage<Snapshot, ByteStream> for S3Backend
where
    Snapshot: Key + S3Metadata,
{
    async fn put_object(
        &self,
        snapshot: &Snapshot,
        byte_stream: ByteStream,
        mission: &Mission,
    ) -> Result<()> {
        let logger = &mission.logger;
        debug!(logger, "upload: {}", snapshot.key());

        let ByteStream {
            mut object,
            length,
            modified_at,
            content_type,
        } = byte_stream;

        let upload_path = object.path().map(std::path::Path::to_path_buf);
        let upload_bytes = if upload_path.is_none() {
            Some(
                object
                    .take_bytes()
                    .ok_or_else(|| Error::PipeError("non-file object has no bytes".to_string()))?,
            )
        } else {
            None
        };

        let mut metadata = self.gen_metadata();
        metadata.insert("clone-last-modified".to_string(), modified_at.to_string());
        metadata.extend(snapshot.s3_meta());
        let key = format!("{}/{}", self.config.prefix, snapshot.key());
        let resolved_content_type = content_type.or_else(|| get_mime(snapshot.key()));

        let put_timeout = put_attempt_timeout(length);
        for attempt in 1..=S3_MAX_ATTEMPTS {
            let body = if let Some(path) = &upload_path {
                S3ByteStream::read_from()
                    .path(path)
                    .build()
                    .await
                    .map_err(|err| s3_error("open upload body", err))?
            } else {
                S3ByteStream::from(upload_bytes.as_ref().expect("checked bytes").clone())
            };

            let req = self
                .client
                .put_object()
                .bucket(self.config.bucket.clone())
                .key(key.clone())
                .body(body)
                .set_metadata(Some(metadata.clone()))
                .content_length(length as i64)
                .set_content_type(resolved_content_type.clone())
                .customize()
                .config_override(
                    aws_sdk_s3::config::Builder::new().timeout_config(s3_put_timeout_config()),
                );

            match tokio::time::timeout(put_timeout, req.send()).await {
                Ok(Ok(_)) => break,
                Ok(Err(err)) if attempt < S3_MAX_ATTEMPTS && is_retryable_s3_error(&err) => {
                    let delay = retry_backoff(attempt);
                    warn!(
                        logger,
                        "transient S3 put object failure for {} (attempt {}/{}); retrying in {}ms: {:?}",
                        snapshot.key(),
                        attempt,
                        S3_MAX_ATTEMPTS,
                        delay.as_millis(),
                        err
                    );
                    tokio::time::sleep(delay).await;
                }
                Ok(Err(err)) => return Err(s3_error("put object", err)),
                Err(_) if attempt < S3_MAX_ATTEMPTS => {
                    let delay = retry_backoff(attempt);
                    warn!(
                        logger,
                        "S3 put object timed out for {} after {:?} (attempt {}/{}); retrying in {}ms",
                        snapshot.key(),
                        put_timeout,
                        attempt,
                        S3_MAX_ATTEMPTS,
                        delay.as_millis()
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(_) => {
                    return Err(s3_error(
                        "put object",
                        format!("timed out after {:?}", put_timeout),
                    ));
                }
            }
        }
        drop(object);

        Ok(())
    }

    async fn delete_object(&self, snapshot: &Snapshot, mission: &Mission) -> Result<()> {
        let key = format!("{}/{}", self.config.prefix, snapshot.key());
        retry_s3("delete object", &mission.logger, || {
            let req = self
                .client
                .delete_object()
                .bucket(self.config.bucket.clone())
                .key(key.clone());
            async move { req.send().await }
        })
        .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryable_s3_status_codes_include_423_locked_and_transient_errors() {
        for status in [423, 429, 500, 502, 503, 504] {
            assert!(
                is_retryable_s3_status(status),
                "HTTP {status} should be retryable"
            );
        }
        for status in [200, 400, 403, 404, 409] {
            assert!(
                !is_retryable_s3_status(status),
                "HTTP {status} must not be retried"
            );
        }
    }

    #[test]
    fn retry_backoff_is_bounded() {
        for attempt in 1..=10 {
            let d = retry_backoff(attempt);
            assert!(d >= Duration::from_millis(S3_BASE_BACKOFF_MS));
            assert!(d <= Duration::from_millis(S3_MAX_BACKOFF_MS + 250));
        }
    }

    #[test]
    fn parses_single_part_md5_etags_and_ignores_multipart() {
        assert_eq!(
            parse_single_part_md5_etag(Some("\"7E01BA5D4A05A6A728A19400AC4646C3\"")),
            Some("7e01ba5d4a05a6a728a19400ac4646c3".to_string())
        );
        assert_eq!(
            parse_single_part_md5_etag(Some("7e01ba5d4a05a6a728a19400ac4646c3")),
            Some("7e01ba5d4a05a6a728a19400ac4646c3".to_string())
        );
        assert_eq!(
            parse_single_part_md5_etag(Some("\"7e01ba5d4a05a6a728a19400ac4646c3-2\"")),
            None
        );
        assert_eq!(parse_single_part_md5_etag(None), None);
    }

    #[test]
    fn explicit_s3_timeout_config_sets_connect_and_read_timeouts() {
        let cfg = s3_timeout_config();
        assert_eq!(cfg.connect_timeout(), Some(S3_CONNECT_TIMEOUT));
        assert_eq!(cfg.read_timeout(), Some(S3_READ_TIMEOUT));
        assert_eq!(cfg.operation_attempt_timeout(), None);
        assert_eq!(cfg.operation_timeout(), None);
    }

    #[test]
    fn put_attempt_timeout_scales_for_large_objects() {
        assert_eq!(put_attempt_timeout(0), Duration::from_secs(300));
        assert_eq!(
            put_attempt_timeout(10 * 1024 * 1024),
            Duration::from_secs(300)
        );
        assert_eq!(
            put_attempt_timeout(2 * 1024 * 1024 * 1024),
            Duration::from_secs(8192)
        );
    }

    #[tokio::test]
    async fn retry_s3_with_timeout_recovers_after_hung_attempt() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let calls = AtomicUsize::new(0);

        let result =
            retry_s3_with_timeout("list objects", &logger, Duration::from_millis(25), || {
                let n = calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n == 0 {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    }
                    Ok::<_, SdkError<()>>(42usize)
                }
            })
            .await;

        assert_eq!(result.unwrap(), 42);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn snapshot_keys_uses_head_object_skips_missing_and_retries_transient_503() {
        use aws_sdk_s3::config::Credentials;
        use indicatif::ProgressBar;
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let flaky_attempts = Arc::new(AtomicUsize::new(0));
        let total_requests = Arc::new(AtomicUsize::new(0));
        let server_flaky = Arc::clone(&flaky_attempts);
        let server_total = Arc::clone(&total_requests);

        let server = tokio::spawn(async move {
            // Expect 4 requests total:
            //   1x HEAD /bucket/flathub/objects/aa/present.commit (deduplicated)
            //   1x HEAD /bucket/flathub/objects/bb/missing.commit -> 404
            //   2x HEAD /bucket/flathub/deltas/cc/flaky -> 503 then 200
            for _ in 0..4 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut req = Vec::new();
                let mut buf = [0u8; 1024];
                while !req.ends_with(b"\r\n\r\n") {
                    let n = socket.read(&mut buf).await.unwrap();
                    assert!(n > 0);
                    req.extend_from_slice(&buf[..n]);
                }
                server_total.fetch_add(1, Ordering::SeqCst);
                let first_line = String::from_utf8_lossy(&req)
                    .lines()
                    .next()
                    .unwrap()
                    .to_string();
                assert!(
                    first_line.starts_with("HEAD "),
                    "expected HEAD request, got: {first_line}"
                );
                let path = first_line.split_whitespace().nth(1).unwrap();
                let resp = match path {
                    "/bucket/flathub/objects/aa/present.commit" => {
                        "HTTP/1.1 200 OK\r\nContent-Length: 1234\r\nETag: \"0123456789abcdef0123456789abcdef\"\r\nx-amz-meta-clone-last-modified: 1700000000\r\nConnection: close\r\n\r\n"
                    }
                    "/bucket/flathub/objects/bb/missing.commit" => {
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    }
                    "/bucket/flathub/deltas/cc/flaky" => {
                        if server_flaky.fetch_add(1, Ordering::SeqCst) == 0 {
                            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        } else {
                            "HTTP/1.1 200 OK\r\nContent-Length: 5678\r\nETag: \"fedcba9876543210fedcba9876543210\"\r\nConnection: close\r\n\r\n"
                        }
                    }
                    other => panic!("unexpected S3 path: {other}"),
                };
                socket.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let s3_conf = aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .region(Region::new("us-east-1"))
            .endpoint_url(format!("http://{addr}"))
            .force_path_style(true)
            .credentials_provider(Credentials::new("test", "test", None, None, "test"))
            .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
            .build();
        let mut backend = S3Backend {
            config: S3Config {
                endpoint: format!("http://{addr}"),
                bucket: "bucket".to_string(),
                prefix: "flathub".to_string(),
                prefix_hint_mode: None,
                scan_metadata: true,
                max_keys: 1000,
            },
            client: S3Client::from_conf(s3_conf),
        };
        let mission = Mission {
            progress: ProgressBar::hidden(),
            client: reqwest::Client::new(),
            logger: slog::Logger::root(slog::Discard, slog::o!()),
        };

        let mut found: Vec<SnapshotMeta> = backend
            .snapshot_keys(
                &[
                    "objects/aa/present.commit".to_string(),
                    "objects/aa/present.commit".to_string(),
                    "objects/bb/missing.commit".to_string(),
                    "deltas/cc/flaky".to_string(),
                ],
                mission,
                &SnapshotConfig {
                    concurrent_resolve: 1,
                },
            )
            .await
            .unwrap();
        found.sort_by(|a, b| a.key.cmp(&b.key));

        assert_eq!(found.len(), 2);
        assert_eq!(found[0].key, "deltas/cc/flaky");
        assert_eq!(found[0].size, Some(5678));
        assert_eq!(
            found[0].md5.as_deref(),
            Some("fedcba9876543210fedcba9876543210")
        );
        assert_eq!(found[0].last_modified, None);

        assert_eq!(found[1].key, "objects/aa/present.commit");
        assert_eq!(found[1].size, Some(1234));
        assert_eq!(
            found[1].md5.as_deref(),
            Some("0123456789abcdef0123456789abcdef")
        );
        assert_eq!(found[1].last_modified, Some(1700000000));

        assert_eq!(flaky_attempts.load(Ordering::SeqCst), 2);
        assert_eq!(total_requests.load(Ordering::SeqCst), 4);
        server.await.unwrap();
    }

    #[test]
    fn put_timeout_config_overrides_and_disables_client_read_timeout() {
        let mut merged = s3_put_timeout_config();
        merged.take_defaults_from(&s3_timeout_config());
        assert_eq!(merged.connect_timeout(), Some(S3_CONNECT_TIMEOUT));
        assert_eq!(merged.read_timeout(), None);
    }

    #[tokio::test]
    async fn put_object_does_not_hit_short_client_read_timeout() {
        use crate::stream_pipe::ByteObject;
        use aws_sdk_s3::config::Credentials;
        use bytes::Bytes;
        use indicatif::ProgressBar;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut req = Vec::new();
            let mut buf = [0u8; 1024];
            let header_end = loop {
                if let Some(pos) = req.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos + 4;
                }
                let n = socket.read(&mut buf).await.unwrap();
                assert!(n > 0);
                req.extend_from_slice(&buf[..n]);
            };
            // Read request body ("hello" = 5 bytes) if not already buffered with headers.
            let mut body_len = req.len() - header_end;
            while body_len < 5 {
                let n = socket.read(&mut buf).await.unwrap();
                assert!(n > 0);
                body_len += n;
            }
            // Delay response past the client's 50ms read_timeout to verify put_object
            // overrides read_timeout instead of aborting prematurely.
            tokio::time::sleep(Duration::from_millis(180)).await;
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nETag: \"5d41402abc4b2a76b9719d911017c592\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        });

        let s3_conf = aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .region(Region::new("us-east-1"))
            .endpoint_url(format!("http://{addr}"))
            .force_path_style(true)
            .credentials_provider(Credentials::new("test", "test", None, None, "test"))
            .retry_config(RetryConfig::disabled())
            .timeout_config(
                TimeoutConfig::builder()
                    .connect_timeout(Duration::from_secs(5))
                    .read_timeout(Duration::from_millis(50))
                    .build(),
            )
            .build();
        let backend = S3Backend {
            config: S3Config {
                endpoint: format!("http://{addr}"),
                bucket: "bucket".to_string(),
                prefix: "homebrew-bottles/bottles".to_string(),
                prefix_hint_mode: None,
                scan_metadata: false,
                max_keys: 1000,
            },
            client: S3Client::from_conf(s3_conf),
        };
        let mission = Mission {
            progress: ProgressBar::hidden(),
            client: reqwest::Client::new(),
            logger: slog::Logger::root(slog::Discard, slog::o!()),
        };

        let byte_stream = ByteStream {
            object: ByteObject::Bytes(Some(Bytes::from_static(b"hello"))),
            length: 5,
            modified_at: 1_700_000_000,
            content_type: Some("application/gzip".to_string()),
        };
        backend
            .put_object(
                &SnapshotMeta::new("joern.bottle.tar.gz".to_string()),
                byte_stream,
                &mission,
            )
            .await
            .unwrap();
        server.await.unwrap();
    }
}
