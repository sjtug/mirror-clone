//! ByteStreamPipe pipes TransferURL to ByteObject.
//!
//! A `ByteStreamPipe` is a wrapper on sources which yields `TransferURL`.
//! After piping a source through `ByteStreamPipe`, it will become a source
//! storage which yields `ByteStream`.
//!
//! Currently, this is done by downloading files to local file system,
//! provide it to target storage, and delete it on dropping file object.
//! We may later refactor it to use in-memory stream or direct reqwest stream.
//!
//! `ByteObject` also has a `Bytes` variant for in-memory bodies (e.g. generated
//! HTML or remote responses collected into `bytes::Bytes`), avoiding temp-file
//! buffering for sources that don't need disk-backed rewindability.

use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};

use crate::common::{Mission, SnapshotConfig, TransferURL};
use crate::error::{Error, Result};
use crate::timeout::{TryTimeoutExt, TryTimeoutFutureExt};
use crate::traits::{Key, Metadata, SnapshotStorage, SourceStorage};
use futures_util::StreamExt;
use slog::{debug, warn};
use tokio::fs::OpenOptions;
use tokio::io::{AsyncSeekExt, AsyncWriteExt, BufWriter};
use url::Url;

const DOWNLOAD_SEND_TIMEOUT: Duration = Duration::from_secs(60);
const DOWNLOAD_CHUNK_TIMEOUT: Duration = Duration::from_secs(60);
const DOWNLOAD_MAX_ATTEMPTS: usize = 4;
const DOWNLOAD_MAX_RESUMES: usize = 64;
const DOWNLOAD_RETRY_BASE: Duration = Duration::from_secs(1);
const SIGNED_URL_REFRESH_MARGIN: Duration = Duration::from_secs(30);

struct TempFileGuard {
    path: Option<String>,
}

impl TempFileGuard {
    fn new(path: String) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(mut self) -> String {
        self.path.take().expect("temp file guard already disarmed")
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn supports_byte_ranges(headers: &reqwest::header::HeaderMap) -> bool {
    headers
        .get_all(reqwest::header::ACCEPT_RANGES)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| {
            v.split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("bytes"))
        })
}

fn select_if_range(headers: &reqwest::header::HeaderMap) -> Option<String> {
    if let Some(etag) = headers
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| v.len() >= 2 && v.starts_with('"') && v.ends_with('"'))
    {
        return Some(etag.to_string());
    }
    headers
        .get(reqwest::header::LAST_MODIFIED)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| DateTime::parse_from_rfc2822(v).is_ok())
        .map(str::to_string)
}

/// Parse `Content-Range: bytes <start>-<end>/<total|*>`.
fn parse_content_range(header: &str) -> Option<(u64, u64, Option<u64>)> {
    let (unit, rest) = header.trim().split_once(' ')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (range_part, total_part) = rest.split_once('/')?;
    let (start_str, end_str) = range_part.split_once('-')?;
    let start: u64 = start_str.trim().parse().ok()?;
    let end: u64 = end_str.trim().parse().ok()?;
    let total = if total_part.trim() == "*" {
        None
    } else {
        Some(total_part.trim().parse::<u64>().ok()?)
    };
    if start > end {
        return None;
    }
    if let Some(t) = total
        && end >= t
    {
        return None;
    }
    Some((start, end, total))
}

// We requested the entire suffix. Never join an unsolicited partial body, a
// different representation, or a range that does not cover that suffix.
fn valid_resume_headers(
    headers: &reqwest::header::HeaderMap,
    offset: u64,
    length: u64,
    validator: &str,
) -> bool {
    use reqwest::header::{CONTENT_LENGTH, CONTENT_RANGE, ETAG, LAST_MODIFIED};
    let Some((start, end, total)) = headers
        .get(CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_content_range)
    else {
        return false;
    };
    let field = if validator.starts_with('"') {
        ETAG
    } else {
        LAST_MODIFIED
    };
    start == offset
        && end.checked_add(1) == Some(length)
        && total.is_none_or(|n| n == length)
        && headers.get(CONTENT_LENGTH).is_none_or(|v| {
            v.to_str().ok().and_then(|v| v.parse::<u64>().ok()) == Some(length - offset)
        })
        && headers.get(field).is_none_or(|v| v == validator)
}

// Signed URLs may carry credentials. Keep them out of retry and failure logs.
fn without_download_url(err: Error) -> Error {
    match err {
        Error::Reqwest(err) => Error::Reqwest(err.without_url()),
        err => err,
    }
}

fn parse_http_last_modified(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    headers
        .get(reqwest::header::LAST_MODIFIED)
        .map(|x| x.as_bytes())
        .and_then(|x| std::str::from_utf8(x).ok())
        .and_then(|header| DateTime::parse_from_rfc2822(header).ok())
        .map(|x| x.timestamp() as u64)
}

fn parse_content_type(headers: &reqwest::header::HeaderMap) -> Option<String> {
    headers
        .get(reqwest::header::CONTENT_TYPE)
        .map(|x| x.as_bytes())
        .and_then(|x| std::str::from_utf8(x).ok())
        .map(|x| x.to_string())
}

fn is_retryable_download_status(status: reqwest::StatusCode) -> bool {
    status.is_server_error()
        || status == reqwest::StatusCode::TOO_MANY_REQUESTS
        || status == reqwest::StatusCode::REQUEST_TIMEOUT
}

fn is_retryable_download_error(err: &Error) -> bool {
    match err {
        Error::TimeoutError(_) => true,
        Error::Reqwest(req_err) => !req_err.is_builder(),
        _ => false,
    }
}

fn is_retryable_source_refresh_error(err: &Error) -> bool {
    is_retryable_download_error(err)
        || matches!(err, Error::HTTPError(status) if is_retryable_download_status(*status))
}

/// Extract an RFC 3339 expiry timestamp from an Azure Blob SAS URL's `se=` query parameter
/// (used by GHCR / `pkg-containers.githubusercontent.com` short-lived signed URLs).
fn parse_signed_url_expiry(raw_url: &str) -> Option<DateTime<Utc>> {
    let parsed = Url::parse(raw_url).ok()?;
    for (k, v) in parsed.query_pairs() {
        if k == "se"
            && let Ok(dt) = DateTime::parse_from_rfc3339(&v)
        {
            return Some(dt.with_timezone(&Utc));
        }
    }
    None
}

fn is_signed_url_expiring(raw_url: &str, now: DateTime<Utc>, margin: Duration) -> bool {
    let margin = chrono::Duration::from_std(margin).unwrap_or_default();
    parse_signed_url_expiry(raw_url).is_some_and(|exp| exp <= now + margin)
}

fn retry_delay(base: Duration, attempt: usize) -> Duration {
    base * (1u32 << attempt.saturating_sub(1).min(10))
}

pub enum ByteObject {
    LocalFile {
        file: Option<tokio::fs::File>,
        path: Option<std::path::PathBuf>,
    },
    /// In-memory body (generated HTML, or a remote response collected into
    /// `bytes::Bytes`).  No temp file is created.
    Bytes(Option<Bytes>),
}

impl ByteObject {
    pub fn use_file(mut self) -> std::path::PathBuf {
        match &mut self {
            ByteObject::LocalFile { file, path } => {
                drop(file.take().unwrap());
                path.take().unwrap()
            }
            ByteObject::Bytes(_) => {
                panic!("use_file called on ByteObject::Bytes");
            }
        }
    }

    pub fn path(&self) -> Option<&std::path::Path> {
        match self {
            ByteObject::LocalFile { path, .. } => path.as_deref(),
            ByteObject::Bytes(_) => None,
        }
    }

    /// Take the in-memory `Bytes` out of this object, leaving it empty.
    /// Returns `None` if this is a `LocalFile` or an already-emptied `Bytes`.
    pub fn take_bytes(&mut self) -> Option<Bytes> {
        match self {
            ByteObject::Bytes(opt) => opt.take(),
            _ => None,
        }
    }
}

impl Drop for ByteObject {
    fn drop(&mut self) {
        match self {
            ByteObject::LocalFile { path, .. } => {
                if let Some(path) = path {
                    // TODO: find a safer way to handle this. Currently, we remove the file
                    // before dropping the file object.
                    if let Err(err) = std::fs::remove_file(&path) {
                        eprintln!("failed to remove cache file: {:?} {:?}", err, path);
                    }
                }
            }
            ByteObject::Bytes(_) => {}
        }
    }
}

pub struct ByteStream {
    pub object: ByteObject,
    pub length: u64,
    pub modified_at: u64,
    pub content_type: Option<String>,
}

pub struct ByteStreamPipe<Source> {
    pub source: Source,
    pub buffer_path: String,
    pub use_snapshot_last_modified: bool,
}

impl<Source> ByteStreamPipe<Source> {
    pub fn new(source: Source, buffer_path: String, use_snapshot_last_modified: bool) -> Self {
        Self {
            source,
            buffer_path,
            use_snapshot_last_modified,
        }
    }

    async fn download_with_policy<Snapshot>(
        &self,
        snapshot: &Snapshot,
        mission: &Mission,
        send_timeout: Duration,
        chunk_timeout: Duration,
        max_attempts: usize,
        retry_base: Duration,
    ) -> Result<ByteStream>
    where
        Snapshot: Key + Metadata,
        Source: SourceStorage<Snapshot, TransferURL>,
    {
        self.download_with_resume_policy(
            snapshot,
            mission,
            send_timeout,
            chunk_timeout,
            max_attempts,
            DOWNLOAD_MAX_RESUMES,
            retry_base,
        )
        .await
    }

    // Some sources (notably Homebrew) probe the network to resolve a URL.
    // A successful probe alone is not download progress: keep the failure count.
    async fn resolve_url_with_retry<Snapshot>(
        &self,
        snapshot: &Snapshot,
        mission: &Mission,
        consecutive_failures: &mut usize,
        max_attempts: usize,
        retry_base: Duration,
        total_bytes: u64,
    ) -> Result<TransferURL>
    where
        Snapshot: Key,
        Source: SourceStorage<Snapshot, TransferURL>,
    {
        loop {
            match self
                .source
                .get_object(snapshot, mission)
                .await
                .map_err(without_download_url)
            {
                Err(err)
                    if *consecutive_failures + 1 < max_attempts
                        && is_retryable_source_refresh_error(&err) =>
                {
                    *consecutive_failures += 1;
                    let delay = retry_delay(retry_base, *consecutive_failures);
                    warn!(
                        mission.logger,
                        "transient error resolving source URL for {} at {} bytes (failure {}/{}): {:?}; retrying in {:?}",
                        snapshot.key(),
                        total_bytes,
                        *consecutive_failures,
                        max_attempts,
                        err,
                        delay
                    );
                    tokio::time::sleep(delay).await;
                }
                result => return result,
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn download_with_resume_policy<Snapshot>(
        &self,
        snapshot: &Snapshot,
        mission: &Mission,
        send_timeout: Duration,
        chunk_timeout: Duration,
        max_attempts: usize,
        max_resumes: usize,
        retry_base: Duration,
    ) -> Result<ByteStream>
    where
        Snapshot: Key + Metadata,
        Source: SourceStorage<Snapshot, TransferURL>,
    {
        let max_attempts = max_attempts.max(1);
        let mut consecutive_failures = 0;
        let mut transfer_url = self
            .resolve_url_with_retry(
                snapshot,
                mission,
                &mut consecutive_failures,
                max_attempts,
                retry_base,
                0,
            )
            .await?;

        // Different snapshot keys can resolve to the same URL concurrently.
        let path = format!("{}/{}.buffer", self.buffer_path, rand::random::<u128>());
        let logger = &mission.logger;
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .read(true)
            .open(&path)
            .await?;
        let guard = TempFileGuard::new(path);
        let mut f = BufWriter::new(file);

        let snapshot_modified_at = snapshot.last_modified();
        let mut total_bytes: u64 = 0;
        let mut expected_length: Option<u64> = None;
        let mut if_range: Option<String> = None;
        let mut modified_at: Option<u64> = if self.use_snapshot_last_modified {
            snapshot_modified_at
        } else {
            None
        };
        let mut content_type: Option<String> = None;

        let mut resumes_used: usize = 0;
        enum NextUrl {
            Initial,
            CheckExpiry,
            Refresh,
        }
        let mut next_url = NextUrl::Initial;

        loop {
            let resume = expected_length
                .zip(if_range.as_deref())
                .filter(|(len, _)| total_bytes > 0 && total_bytes < *len);
            let resuming = resume.is_some();

            // Check expiry only on reuse, including retries that restart from zero.
            let url_refreshed_this_iter = match next_url {
                NextUrl::Initial => false,
                NextUrl::CheckExpiry => {
                    is_signed_url_expiring(&transfer_url.0, Utc::now(), SIGNED_URL_REFRESH_MARGIN)
                }
                NextUrl::Refresh => true,
            };
            if url_refreshed_this_iter {
                debug!(
                    logger,
                    "refreshing source URL for {} at {} bytes",
                    snapshot.key(),
                    total_bytes
                );
                transfer_url = self
                    .resolve_url_with_retry(
                        snapshot,
                        mission,
                        &mut consecutive_failures,
                        max_attempts,
                        retry_base,
                        total_bytes,
                    )
                    .await?;
            }
            next_url = NextUrl::CheckExpiry;

            let prev_high_water = total_bytes;
            if !resuming && total_bytes > 0 {
                f.flush().await?;
                f.get_mut().set_len(0).await?;
                f.seek(std::io::SeekFrom::Start(0)).await?;
                total_bytes = 0;
            }

            let mut req = mission.client.get(&transfer_url.0);
            if let Some((_, validator)) = resume {
                req = req
                    .header(reqwest::header::RANGE, format!("bytes={total_bytes}-"))
                    .header(reqwest::header::IF_RANGE, validator);
            }

            let response = match req
                .send()
                .timeout(send_timeout)
                .await
                .into_result()
                .map_err(without_download_url)
            {
                Ok(resp) => resp,
                Err(err)
                    if consecutive_failures + 1 < max_attempts
                        && is_retryable_download_error(&err) =>
                {
                    consecutive_failures += 1;
                    let delay = retry_delay(retry_base, consecutive_failures);
                    warn!(
                        logger,
                        "transient request error downloading {} at {} bytes (failure {}/{}): {:?}; retrying in {:?}",
                        snapshot.key(),
                        total_bytes,
                        consecutive_failures,
                        max_attempts,
                        err,
                        delay
                    );
                    tokio::time::sleep(delay).await;
                    continue;
                }
                Err(err) => return Err(err),
            };

            let status = response.status();
            if let Some((length, validator)) = resume
                && status == reqwest::StatusCode::PARTIAL_CONTENT
            {
                if !valid_resume_headers(response.headers(), total_bytes, length, validator) {
                    if consecutive_failures + 1 < max_attempts {
                        consecutive_failures += 1;
                        let delay = retry_delay(retry_base, consecutive_failures);
                        warn!(
                            logger,
                            "unexpected Content-Range resuming {} at {} bytes (failure {}/{}); restarting from 0 in {:?}",
                            snapshot.key(),
                            total_bytes,
                            consecutive_failures,
                            max_attempts,
                            delay
                        );
                        f.flush().await?;
                        f.get_mut().set_len(0).await?;
                        f.seek(std::io::SeekFrom::Start(0)).await?;
                        total_bytes = 0;
                        expected_length = None;
                        if_range = None;
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    return Err(Error::PipeError(format!(
                        "unexpected Content-Range resuming {} at {} bytes",
                        snapshot.key(),
                        total_bytes
                    )));
                }
                debug!(
                    logger,
                    "resume download: {} from {}/{}",
                    snapshot.key(),
                    total_bytes,
                    length
                );
            } else if status == reqwest::StatusCode::OK {
                if total_bytes > 0 {
                    f.flush().await?;
                    f.get_mut().set_len(0).await?;
                    f.seek(std::io::SeekFrom::Start(0)).await?;
                    total_bytes = 0;
                }
                expected_length = response.content_length();
                // Without a validator, a new request must restart rather than
                // risk combining bytes from two versions of the object.
                if_range = if supports_byte_ranges(response.headers()) {
                    select_if_range(response.headers())
                } else {
                    None
                };
                content_type = parse_content_type(response.headers());

                let http_modified_at = parse_http_last_modified(response.headers());
                let resolved_modified_at = if self.use_snapshot_last_modified {
                    snapshot_modified_at
                } else {
                    http_modified_at
                };
                let resolved_modified_at = resolved_modified_at
                    .ok_or_else(|| Error::PipeError("no modified time".to_string()))?;
                modified_at = Some(resolved_modified_at);

                if let Some(snapshot_modified_at) = snapshot_modified_at
                    && let Some(http_modified_at) = http_modified_at
                    && snapshot_modified_at != http_modified_at
                {
                    warn!(
                        mission.logger,
                        "mismatch modified time: http={}, snapshot={}",
                        http_modified_at,
                        snapshot_modified_at
                    );
                }

                debug!(logger, "download: {} {:?}", snapshot.key(), expected_length);
            } else if resuming && status == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
                if consecutive_failures + 1 < max_attempts {
                    consecutive_failures += 1;
                    let delay = retry_delay(retry_base, consecutive_failures);
                    warn!(
                        logger,
                        "HTTP 416 resuming {} at {} bytes (failure {}/{}); restarting from 0 in {:?}",
                        snapshot.key(),
                        total_bytes,
                        consecutive_failures,
                        max_attempts,
                        delay
                    );
                    f.flush().await?;
                    f.get_mut().set_len(0).await?;
                    f.seek(std::io::SeekFrom::Start(0)).await?;
                    total_bytes = 0;
                    expected_length = None;
                    if_range = None;
                    tokio::time::sleep(delay).await;
                    continue;
                }
                return Err(Error::HTTPError(status));
            } else if resuming
                && matches!(
                    status,
                    reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
                )
            {
                if !url_refreshed_this_iter && resumes_used < max_resumes {
                    resumes_used += 1;
                    warn!(
                        logger,
                        "HTTP {} resuming {} at {} bytes (resume {}/{}); refreshing source URL in {:?}",
                        status,
                        snapshot.key(),
                        total_bytes,
                        resumes_used,
                        max_resumes,
                        retry_base
                    );
                    next_url = NextUrl::Refresh;
                    tokio::time::sleep(retry_base).await;
                    continue;
                }
                return Err(Error::HTTPError(status));
            } else if is_retryable_download_status(status)
                && consecutive_failures + 1 < max_attempts
            {
                consecutive_failures += 1;
                let delay = retry_delay(retry_base, consecutive_failures);
                warn!(
                    logger,
                    "transient HTTP {} downloading {} at {} bytes (failure {}/{}); retrying in {:?}",
                    status,
                    snapshot.key(),
                    total_bytes,
                    consecutive_failures,
                    max_attempts,
                    delay
                );
                tokio::time::sleep(delay).await;
                continue;
            } else {
                return Err(Error::HTTPError(status));
            }

            let mut stream = response.bytes_stream();
            let mut stream_err: Option<Error> = None;
            loop {
                match tokio::time::timeout(chunk_timeout, stream.next()).await {
                    Ok(Some(Ok(content))) => {
                        f.write_all(&content).await?;
                        total_bytes += content.len() as u64;
                    }
                    Ok(Some(Err(err))) => {
                        let err = Error::Reqwest(err.without_url());
                        if !is_retryable_download_error(&err) {
                            return Err(err);
                        }
                        stream_err = Some(err);
                        break;
                    }
                    Ok(None) => break,
                    Err(_) => {
                        stream_err = Some(Error::TimeoutError(()));
                        break;
                    }
                }
            }
            f.flush().await?;

            if stream_err.is_none()
                && let Some(expected) = expected_length
                && total_bytes != expected
            {
                stream_err = Some(Error::PipeError(format!(
                    "content length mismatch: {total_bytes}/{expected}"
                )));
            }
            if let Some(err) = stream_err {
                let made_resumable_progress = total_bytes > prev_high_water
                    && if_range.is_some()
                    && expected_length.is_some_and(|len| total_bytes < len);
                let delay = if made_resumable_progress {
                    if resumes_used >= max_resumes {
                        return Err(err);
                    }
                    resumes_used += 1;
                    consecutive_failures = 0;
                    retry_base
                } else {
                    consecutive_failures += 1;
                    if consecutive_failures >= max_attempts {
                        return Err(err);
                    }
                    retry_delay(retry_base, consecutive_failures)
                };
                warn!(
                    logger,
                    "download interrupted for {} at {}/{:?} bytes (failures {}/{}, resumes {}/{}): {}; retrying in {:?}",
                    snapshot.key(),
                    total_bytes,
                    expected_length,
                    consecutive_failures,
                    max_attempts,
                    resumes_used,
                    max_resumes,
                    err,
                    delay
                );
                tokio::time::sleep(delay).await;
                continue;
            }

            let modified_at =
                modified_at.ok_or_else(|| Error::PipeError("no modified time".to_string()))?;

            let mut f = f.into_inner();
            f.seek(std::io::SeekFrom::Start(0)).await?;
            let final_path = guard.disarm();

            // TODO: check snapshot http modified_at consistency
            return Ok(ByteStream {
                object: ByteObject::LocalFile {
                    file: Some(f),
                    path: Some(final_path.into()),
                },
                length: total_bytes,
                modified_at,
                content_type,
            });
        }
    }
}

#[async_trait]
impl<Snapshot, Source> SnapshotStorage<Snapshot> for ByteStreamPipe<Source>
where
    Snapshot: Send + 'static,
    Source: SnapshotStorage<Snapshot> + Send,
{
    async fn snapshot(
        &mut self,
        mission: Mission,
        config: &SnapshotConfig,
    ) -> Result<Vec<Snapshot>> {
        self.source.snapshot(mission, config).await
    }

    fn is_partial_snapshot(&self) -> bool {
        self.source.is_partial_snapshot()
    }

    fn incremental_delete_prefixes(&self) -> Vec<String> {
        self.source.incremental_delete_prefixes()
    }

    fn allow_missing_on_get(&self, key: &str) -> bool {
        self.source.allow_missing_on_get(key)
    }

    fn max_skipped_checksum_mismatches(&self) -> usize {
        self.source.max_skipped_checksum_mismatches()
    }

    async fn on_transfer_complete(&self, dry_run: bool) -> Result<()> {
        self.source.on_transfer_complete(dry_run).await
    }

    fn info(&self) -> String {
        format!(
            "StreamPipe buffered to {} <{}>",
            self.buffer_path,
            self.source.info()
        )
    }
}

#[async_trait]
impl<Snapshot, Source> SourceStorage<Snapshot, ByteStream> for ByteStreamPipe<Source>
where
    Snapshot: Key + Metadata,
    Source: SourceStorage<Snapshot, TransferURL>,
{
    async fn get_object(&self, snapshot: &Snapshot, mission: &Mission) -> Result<ByteStream> {
        self.download_with_policy(
            snapshot,
            mission,
            DOWNLOAD_SEND_TIMEOUT,
            DOWNLOAD_CHUNK_TIMEOUT,
            DOWNLOAD_MAX_ATTEMPTS,
            DOWNLOAD_RETRY_BASE,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::SnapshotPath;
    use indicatif::ProgressBar;
    use slog::{Discard, Logger, o};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    struct StaticUrlSource {
        urls: Vec<String>,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl SourceStorage<SnapshotPath, TransferURL> for StaticUrlSource {
        async fn get_object(
            &self,
            _snapshot: &SnapshotPath,
            _mission: &Mission,
        ) -> Result<TransferURL> {
            let idx = self.calls.fetch_add(1, Ordering::SeqCst);
            let url = &self.urls[idx.min(self.urls.len() - 1)];
            Ok(TransferURL(url.clone()))
        }
    }

    fn test_mission() -> Mission {
        Mission {
            progress: ProgressBar::hidden(),
            client: reqwest::Client::builder().no_proxy().build().unwrap(),
            logger: Logger::root(Discard, o!()),
        }
    }

    fn make_temp_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "mirror-clone-stream-pipe-{}-{}-{}",
            label,
            std::process::id(),
            rand::random::<u64>()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    async fn read_http_request(socket: &mut tokio::net::TcpStream) -> String {
        let mut req = Vec::new();
        let mut buf = [0u8; 1024];
        while !req.ends_with(b"\r\n\r\n") {
            let n = socket.read(&mut buf).await.unwrap();
            assert!(n > 0);
            req.extend_from_slice(&buf[..n]);
        }
        String::from_utf8(req).unwrap()
    }

    async fn read_stream_bytes(mut stream: ByteStream) -> Vec<u8> {
        let mut out = Vec::new();
        if let ByteObject::LocalFile {
            file: Some(ref mut f),
            ..
        } = stream.object
        {
            f.read_to_end(&mut out).await.unwrap();
        } else {
            panic!("expected ByteObject::LocalFile");
        }
        out
    }

    struct ScriptedUrlSource {
        resolutions: std::sync::Mutex<std::collections::VecDeque<Result<TransferURL>>>,
    }

    #[async_trait]
    impl SourceStorage<SnapshotPath, TransferURL> for ScriptedUrlSource {
        async fn get_object(
            &self,
            _snapshot: &SnapshotPath,
            _mission: &Mission,
        ) -> Result<TransferURL> {
            self.resolutions
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected URL resolution")
        }
    }

    const UNAVAILABLE: &[u8] =
        b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    const COMPLETE: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nLast-Modified: Thu, 03 Dec 2026 06:57:13 GMT\r\nConnection: close\r\n\r\ndone";
    const EXPIRING: &str = "/old?se=2020-01-01T00%3A00%3A00Z";

    // These scripts exercise retries without Range, including restarts after discarded bytes.
    async fn scripted_download(
        resolutions: Vec<Result<&str>>,
        requests: Vec<(&'static str, &'static [u8])>,
    ) -> Result<Vec<u8>> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let source = ScriptedUrlSource {
            resolutions: std::sync::Mutex::new(
                resolutions
                    .into_iter()
                    .map(|step| step.map(|path| TransferURL(format!("http://{addr}{path}"))))
                    .collect(),
            ),
        };
        let dir = make_temp_dir("script");
        // A failing initial lookup must not even require a usable buffer directory.
        let buffer_path = if requests.is_empty() {
            dir.join("absent")
        } else {
            dir.clone()
        };
        let server = tokio::spawn(async move {
            for (path, response) in requests {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = read_http_request(&mut socket).await;
                assert!(request.starts_with(&format!("GET {path} ")), "{request}");
                assert!(!request.to_ascii_lowercase().contains("\r\nrange:"));
                socket.write_all(response).await.unwrap();
            }
        });
        let pipe = ByteStreamPipe::new(source, buffer_path.to_string_lossy().into_owned(), false);
        let result = pipe
            .download_with_policy(
                &SnapshotPath::new("bottle".into()),
                &test_mission(),
                Duration::from_secs(2),
                Duration::from_secs(2),
                DOWNLOAD_MAX_ATTEMPTS,
                Duration::ZERO,
            )
            .await;
        let bytes = match result {
            Ok(stream) => Ok(read_stream_bytes(stream).await),
            Err(err) => Err(err),
        };
        std::fs::remove_dir(dir).expect("temporary buffer was not cleaned up");
        assert!(
            pipe.source.resolutions.lock().unwrap().is_empty(),
            "missing URL resolution"
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("missing download request")
            .unwrap();
        bytes
    }

    #[tokio::test]
    async fn retries_initial_resolution_after_503() {
        let bytes = scripted_download(
            vec![
                Err(Error::HTTPError(reqwest::StatusCode::SERVICE_UNAVAILABLE)),
                Ok("/ok"),
            ],
            vec![("/ok", COMPLETE)],
        )
        .await
        .unwrap();
        assert_eq!(bytes, b"done");
    }

    #[tokio::test]
    async fn stops_after_four_initial_resolution_timeouts() {
        let resolutions = (0..4).map(|_| Err(Error::TimeoutError(()))).collect();
        let err = scripted_download(resolutions, vec![]).await.unwrap_err();
        assert!(matches!(err, Error::TimeoutError(())));
    }

    #[tokio::test]
    async fn initial_resolution_404_is_not_retried() {
        let err = scripted_download(
            vec![Err(Error::HTTPError(reqwest::StatusCode::NOT_FOUND))],
            vec![],
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err,
            Error::HTTPError(reqwest::StatusCode::NOT_FOUND)
        ));
    }

    #[tokio::test]
    async fn initial_resolution_refresh_and_download_share_failure_budget() {
        // Four consecutive failures: lookup, GET, refresh, GET. Resolving a URL is not progress.
        let err = scripted_download(
            vec![
                Err(Error::TimeoutError(())),
                Ok(EXPIRING),
                Err(Error::TimeoutError(())),
                Ok("/fresh"),
            ],
            vec![(EXPIRING, UNAVAILABLE), ("/fresh", UNAVAILABLE)],
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err,
            Error::HTTPError(reqwest::StatusCode::SERVICE_UNAVAILABLE)
        ));
    }

    #[tokio::test]
    async fn refreshes_expiring_url_after_503_at_zero_bytes() {
        let bytes = scripted_download(
            vec![Ok(EXPIRING), Ok("/fresh")],
            vec![(EXPIRING, UNAVAILABLE), ("/fresh", COMPLETE)],
        )
        .await
        .unwrap();
        assert_eq!(bytes, b"done");
    }

    #[tokio::test]
    async fn refreshes_expiring_url_on_non_resumable_restart() {
        let truncated = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nLast-Modified: Thu, 03 Dec 2026 06:57:13 GMT\r\nConnection: close\r\n\r\nxx";
        let bytes = scripted_download(
            vec![Ok(EXPIRING), Ok("/fresh")],
            vec![(EXPIRING, truncated), ("/fresh", COMPLETE)],
        )
        .await
        .unwrap();
        assert_eq!(bytes, b"done");
    }

    #[test]
    fn parses_valid_and_rejects_invalid_content_range() {
        assert_eq!(
            parse_content_range("bytes 10-19/20"),
            Some((10, 19, Some(20)))
        );
        assert_eq!(parse_content_range("BYTES 0-0/*"), Some((0, 0, None)));
        assert_eq!(parse_content_range("bytes 10-9/20"), None);
        assert_eq!(parse_content_range("bytes 10-20/20"), None);
        assert_eq!(parse_content_range("items 0-5/10"), None);
    }

    #[test]
    fn resume_requires_consistent_range_and_validator() {
        use reqwest::header::{CONTENT_LENGTH, CONTENT_RANGE, ETAG, HeaderMap, HeaderValue};
        let mut headers = HeaderMap::new();
        headers.insert(ETAG, HeaderValue::from_static("W/\"weak\""));
        assert!(select_if_range(&headers).is_none());
        headers.insert(ETAG, HeaderValue::from_static("\"first\""));
        headers.insert(CONTENT_RANGE, HeaderValue::from_static("bytes 5-9/10"));
        let valid = |h: &HeaderMap| valid_resume_headers(h, 5, 10, "\"first\"");
        assert!(valid(&headers));
        assert!(!valid_resume_headers(&headers, 5, 10, "\"other\""));
        headers.insert(CONTENT_LENGTH, HeaderValue::from_static("3"));
        assert!(!valid(&headers));
        headers.remove(CONTENT_LENGTH);
        for range in ["bytes 4-9/10", "bytes 5-8/10", "bytes 5-9/11"] {
            headers.insert(CONTENT_RANGE, HeaderValue::from_static(range));
            assert!(!valid(&headers));
        }
    }

    #[tokio::test]
    async fn resumes_truncated_download_with_range_and_if_range() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let full_body = b"0123456789abcdefghij";

        let server = tokio::spawn(async move {
            // Attempt 1: advertise Accept-Ranges + strong ETag, send first 10 bytes, then drop TCP.
            let (mut socket, _) = listener.accept().await.unwrap();
            let req1 = read_http_request(&mut socket).await.to_ascii_lowercase();
            assert!(!req1.contains("\r\nrange:"));
            let hdr1 = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nETag: \"abc123\"\r\nLast-Modified: Thu, 03 Dec 2026 06:57:13 GMT\r\nConnection: close\r\n\r\n",
                full_body.len()
            );
            socket.write_all(hdr1.as_bytes()).await.unwrap();
            socket.write_all(&full_body[..10]).await.unwrap();
            drop(socket);

            // Attempt 2: expect Range: bytes=10- + If-Range: "abc123", respond 206 with tail.
            let (mut socket, _) = listener.accept().await.unwrap();
            let req2 = read_http_request(&mut socket).await;
            let req2_lower = req2.to_ascii_lowercase();
            assert!(
                req2_lower.contains("\r\nrange: bytes=10-\r\n"),
                "expected Range header in: {req2}"
            );
            assert!(
                req2_lower.contains("\r\nif-range: \"abc123\"\r\n"),
                "expected If-Range header in: {req2}"
            );
            let tail = &full_body[10..];
            let hdr2 = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 10-{}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                full_body.len() - 1,
                full_body.len(),
                tail.len()
            );
            socket.write_all(hdr2.as_bytes()).await.unwrap();
            socket.write_all(tail).await.unwrap();
        });

        let dir = make_temp_dir("resume");
        let calls = Arc::new(AtomicUsize::new(0));
        let pipe = ByteStreamPipe::new(
            StaticUrlSource {
                urls: vec![format!("http://{addr}/delta/0")],
                calls: Arc::clone(&calls),
            },
            dir.to_string_lossy().into_owned(),
            false,
        );

        let stream = pipe
            .download_with_policy(
                &SnapshotPath::new("deltas/aa/0".to_string()),
                &test_mission(),
                Duration::from_secs(2),
                Duration::from_secs(2),
                4,
                Duration::from_millis(10),
            )
            .await
            .unwrap();
        assert_eq!(stream.length, full_body.len() as u64);
        assert_eq!(read_stream_bytes(stream).await, full_body);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn returns_404_when_range_resume_segment_vanishes_and_cleans_temp_file() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let server_reqs = Arc::clone(&requests);

        let server = tokio::spawn(async move {
            // Attempt 1: send first 10 of 20 bytes then drop (mirrors Fastly 20 MiB segment abort).
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut socket).await;
            server_reqs.fetch_add(1, Ordering::SeqCst);
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 20\r\nAccept-Ranges: bytes\r\nLast-Modified: Thu, 03 Dec 2026 06:57:13 GMT\r\nConnection: close\r\n\r\n0123456789",
                )
                .await
                .unwrap();
            drop(socket);

            // Attempt 2: Range request for missing second segment returns 404.
            let (mut socket, _) = listener.accept().await.unwrap();
            let req2 = read_http_request(&mut socket).await.to_ascii_lowercase();
            server_reqs.fetch_add(1, Ordering::SeqCst);
            assert!(req2.contains("\r\nrange: bytes=10-\r\n"));
            socket
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        });

        let dir = make_temp_dir("vanished-404");
        let pipe = ByteStreamPipe::new(
            StaticUrlSource {
                urls: vec![format!("http://{addr}/delta/0")],
                calls: Arc::new(AtomicUsize::new(0)),
            },
            dir.to_string_lossy().into_owned(),
            false,
        );

        let err = match pipe
            .download_with_policy(
                &SnapshotPath::new("deltas/aa/0".to_string()),
                &test_mission(),
                Duration::from_secs(2),
                Duration::from_secs(2),
                4,
                Duration::from_millis(10),
            )
            .await
        {
            Ok(_) => panic!("expected 404 error when resumed segment vanished"),
            Err(err) => err,
        };
        assert!(matches!(
            err,
            Error::HTTPError(reqwest::StatusCode::NOT_FOUND)
        ));
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        server.await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn restarts_from_zero_when_if_range_returns_200() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let new_body = b"fresh-object-version";

        let server = tokio::spawn(async move {
            // Attempt 1: send partial old body then drop.
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut socket).await;
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 20\r\nAccept-Ranges: bytes\r\nETag: \"v1\"\r\nLast-Modified: Thu, 03 Dec 2026 06:57:13 GMT\r\nConnection: close\r\n\r\nold-prefix",
                )
                .await
                .unwrap();
            drop(socket);

            // Attempt 2: ETag mismatch -> server responds 200 OK with full new body.
            let (mut socket, _) = listener.accept().await.unwrap();
            let req2 = read_http_request(&mut socket).await.to_ascii_lowercase();
            assert!(req2.contains("\r\nrange: bytes=10-\r\n"));
            let hdr2 = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"v2\"\r\nLast-Modified: Thu, 03 Dec 2026 07:00:00 GMT\r\nConnection: close\r\n\r\n",
                new_body.len()
            );
            socket.write_all(hdr2.as_bytes()).await.unwrap();
            socket.write_all(new_body).await.unwrap();
        });

        let dir = make_temp_dir("restart-200");
        let pipe = ByteStreamPipe::new(
            StaticUrlSource {
                urls: vec![format!("http://{addr}/obj")],
                calls: Arc::new(AtomicUsize::new(0)),
            },
            dir.to_string_lossy().into_owned(),
            false,
        );

        let stream = pipe
            .download_with_policy(
                &SnapshotPath::new("obj".to_string()),
                &test_mission(),
                Duration::from_secs(2),
                Duration::from_secs(2),
                4,
                Duration::from_millis(10),
            )
            .await
            .unwrap();
        assert_eq!(stream.length, new_body.len() as u64);
        assert_eq!(read_stream_bytes(stream).await, new_body);
        server.await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn retries_after_503_and_chunk_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // Attempt 1: 503 Service Unavailable
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut socket).await;
            socket
                .write_all(
                    b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();

            // Attempt 2: stall mid-body past chunk_timeout
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut socket).await;
            tokio::spawn(async move {
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nLast-Modified: Thu, 03 Dec 2026 06:57:13 GMT\r\nConnection: close\r\n\r\n1234",
                    )
                    .await;
                tokio::time::sleep(Duration::from_millis(400)).await;
            });

            // Attempt 3: succeeds cleanly
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut socket).await;
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nLast-Modified: Thu, 03 Dec 2026 06:57:13 GMT\r\nConnection: close\r\n\r\n0123456789",
                )
                .await
                .unwrap();
        });

        let dir = make_temp_dir("timeout-503");
        let pipe = ByteStreamPipe::new(
            StaticUrlSource {
                urls: vec![format!("http://{addr}/obj")],
                calls: Arc::new(AtomicUsize::new(0)),
            },
            dir.to_string_lossy().into_owned(),
            false,
        );

        let stream = pipe
            .download_with_policy(
                &SnapshotPath::new("obj".to_string()),
                &test_mission(),
                Duration::from_secs(2),
                Duration::from_millis(80),
                4,
                Duration::from_millis(10),
            )
            .await
            .unwrap();
        assert_eq!(stream.length, 10);
        assert_eq!(read_stream_bytes(stream).await, b"0123456789");
        server.await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn refreshes_source_url_when_resumed_request_gets_403() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // Attempt 1 on /signed-v1: partial body then drop.
            let (mut socket, _) = listener.accept().await.unwrap();
            let req1 = read_http_request(&mut socket).await;
            assert!(req1.starts_with("GET /signed-v1 "));
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nAccept-Ranges: bytes\r\nLast-Modified: Thu, 03 Dec 2026 06:57:13 GMT\r\nConnection: close\r\n\r\n01234",
                )
                .await
                .unwrap();
            drop(socket);

            // Attempt 2 on /signed-v1: expired signature returns 403.
            let (mut socket, _) = listener.accept().await.unwrap();
            let req2 = read_http_request(&mut socket).await;
            assert!(req2.starts_with("GET /signed-v1 "));
            socket
                .write_all(
                    b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();

            // Attempt 3 on /signed-v2 (refreshed URL): resumes with Range: bytes=5- and succeeds.
            let (mut socket, _) = listener.accept().await.unwrap();
            let req3 = read_http_request(&mut socket).await;
            assert!(req3.starts_with("GET /signed-v2 "));
            assert!(
                req3.to_ascii_lowercase()
                    .contains("\r\nrange: bytes=5-\r\n")
            );
            socket
                .write_all(
                    b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 5-9/10\r\nContent-Length: 5\r\nConnection: close\r\n\r\n56789",
                )
                .await
                .unwrap();
        });

        let dir = make_temp_dir("refresh-403");
        let calls = Arc::new(AtomicUsize::new(0));
        let pipe = ByteStreamPipe::new(
            StaticUrlSource {
                urls: vec![
                    format!("http://{addr}/signed-v1"),
                    format!("http://{addr}/signed-v2"),
                ],
                calls: Arc::clone(&calls),
            },
            dir.to_string_lossy().into_owned(),
            false,
        );

        let stream = pipe
            .download_with_policy(
                &SnapshotPath::new("bottle.tar.gz".to_string()),
                &test_mission(),
                Duration::from_secs(2),
                Duration::from_secs(2),
                4,
                Duration::from_millis(10),
            )
            .await
            .unwrap();
        assert_eq!(stream.length, 10);
        assert_eq!(read_stream_bytes(stream).await, b"0123456789");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        server.await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn parses_and_checks_azure_sas_expiry() {
        let now = DateTime::parse_from_rfc3339("2026-12-08T16:04:40Z")
            .unwrap()
            .with_timezone(&Utc);
        let expiring_url = "https://pkg-containers.githubusercontent.com/ghcrblobs03/blobs/sha256:abc?se=2026-12-08T16%3A05%3A00Z&sig=xyz";
        let fresh_url = "https://pkg-containers.githubusercontent.com/ghcrblobs03/blobs/sha256:abc?se=2026-12-08T16%3A10%3A00Z&sig=xyz";
        let plain_url = "https://example.com/archive.tar.gz";

        assert!(is_signed_url_expiring(
            expiring_url,
            now,
            Duration::from_secs(30)
        ));
        assert!(!is_signed_url_expiring(
            expiring_url,
            now,
            Duration::from_secs(10)
        ));
        assert!(!is_signed_url_expiring(
            fresh_url,
            now,
            Duration::from_secs(30)
        ));
        assert!(!is_signed_url_expiring(
            plain_url,
            now,
            Duration::from_secs(30)
        ));
    }

    #[tokio::test]
    async fn proactively_refreshes_expired_sas_url_across_many_resumes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let full_body = b"0123456789abcdefghijklmno"; // 25 bytes across 5 chunks of 5 bytes

        let server = tokio::spawn(async move {
            for idx in 0..5usize {
                let (mut socket, _) = listener.accept().await.unwrap();
                let req = read_http_request(&mut socket).await;
                let expected_prefix = format!("GET /sas-v{}?", idx + 1);
                assert!(
                    req.starts_with(&expected_prefix),
                    "expected proactive refresh to {expected_prefix}, got: {req}"
                );
                let start = idx * 5;
                let chunk = &full_body[start..start + 5];
                if idx == 0 {
                    assert!(!req.to_ascii_lowercase().contains("\r\nrange:"));
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nLast-Modified: Thu, 03 Dec 2026 06:57:13 GMT\r\nConnection: close\r\n\r\n",
                        full_body.len()
                    );
                    socket.write_all(hdr.as_bytes()).await.unwrap();
                } else {
                    assert!(
                        req.to_ascii_lowercase()
                            .contains(&format!("\r\nrange: bytes={start}-\r\n")),
                        "expected Range bytes={start}- in: {req}"
                    );
                    let hdr = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {}-{}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        start,
                        full_body.len() - 1,
                        full_body.len(),
                        full_body.len() - start
                    );
                    socket.write_all(hdr.as_bytes()).await.unwrap();
                }
                socket.write_all(chunk).await.unwrap();
                drop(socket);
            }
        });

        let dir = make_temp_dir("sas-proactive");
        let calls = Arc::new(AtomicUsize::new(0));
        // Each URL carries an already-expired `se=` timestamp so every resume proactively refreshes
        // without hitting a wasted 403 round-trip, spanning 5 windows (> max_attempts=4).
        let urls = (1..=5)
            .map(|i| format!("http://{addr}/sas-v{i}?se=2020-01-01T00%3A00%3A00Z"))
            .collect();
        let pipe = ByteStreamPipe::new(
            StaticUrlSource {
                urls,
                calls: Arc::clone(&calls),
            },
            dir.to_string_lossy().into_owned(),
            false,
        );

        let stream = pipe
            .download_with_policy(
                &SnapshotPath::new("joern.bottle.tar.gz".to_string()),
                &test_mission(),
                Duration::from_secs(2),
                Duration::from_secs(2),
                4,
                Duration::from_millis(5),
            )
            .await
            .unwrap();
        assert_eq!(stream.length, full_body.len() as u64);
        assert_eq!(read_stream_bytes(stream).await, full_body);
        assert_eq!(calls.load(Ordering::SeqCst), 5);
        server.await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn refreshes_opaque_signed_url_on_403_across_more_than_max_attempts_resumes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let full_body = b"aaaaabbbbbcccccdddddeeeee"; // 25 bytes across 5 windows

        let server = tokio::spawn(async move {
            for idx in 0..5usize {
                if idx > 0 {
                    // First resume attempt on stale opaque URL gets 403.
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let req = read_http_request(&mut socket).await;
                    assert!(req.starts_with(&format!("GET /tok-v{idx} ")));
                    socket
                        .write_all(
                            b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                }

                let (mut socket, _) = listener.accept().await.unwrap();
                let req = read_http_request(&mut socket).await;
                assert!(req.starts_with(&format!("GET /tok-v{} ", idx + 1)));
                let start = idx * 5;
                let chunk = &full_body[start..start + 5];
                if idx == 0 {
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nLast-Modified: Thu, 03 Dec 2026 06:57:13 GMT\r\nConnection: close\r\n\r\n",
                        full_body.len()
                    );
                    socket.write_all(hdr.as_bytes()).await.unwrap();
                } else {
                    let hdr = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {}-{}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        start,
                        full_body.len() - 1,
                        full_body.len(),
                        full_body.len() - start
                    );
                    socket.write_all(hdr.as_bytes()).await.unwrap();
                }
                socket.write_all(chunk).await.unwrap();
                drop(socket);
            }
        });

        let dir = make_temp_dir("opaque-403-many");
        let calls = Arc::new(AtomicUsize::new(0));
        let urls = (1..=5).map(|i| format!("http://{addr}/tok-v{i}")).collect();
        let pipe = ByteStreamPipe::new(
            StaticUrlSource {
                urls,
                calls: Arc::clone(&calls),
            },
            dir.to_string_lossy().into_owned(),
            false,
        );

        let stream = pipe
            .download_with_policy(
                &SnapshotPath::new("joern.bottle.tar.gz".to_string()),
                &test_mission(),
                Duration::from_secs(2),
                Duration::from_secs(2),
                4,
                Duration::from_millis(5),
            )
            .await
            .unwrap();
        assert_eq!(stream.length, full_body.len() as u64);
        assert_eq!(read_stream_bytes(stream).await, full_body);
        assert_eq!(calls.load(Ordering::SeqCst), 5);
        server.await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn fails_fast_when_freshly_refreshed_url_returns_403() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // Attempt 1 on /v1: partial body then drop.
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut socket).await;
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nAccept-Ranges: bytes\r\nLast-Modified: Thu, 03 Dec 2026 06:57:13 GMT\r\nConnection: close\r\n\r\n01234",
                )
                .await
                .unwrap();
            drop(socket);

            // Attempt 2 on /v1: 403 triggers refresh to /v2.
            let (mut socket, _) = listener.accept().await.unwrap();
            let req2 = read_http_request(&mut socket).await;
            assert!(req2.starts_with("GET /v1 "));
            socket
                .write_all(
                    b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();

            // Attempt 3 on freshly refreshed /v2: still 403 -> must fail immediately.
            let (mut socket, _) = listener.accept().await.unwrap();
            let req3 = read_http_request(&mut socket).await;
            assert!(req3.starts_with("GET /v2 "));
            socket
                .write_all(
                    b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        });

        let dir = make_temp_dir("fresh-403-fail-fast");
        let calls = Arc::new(AtomicUsize::new(0));
        let pipe = ByteStreamPipe::new(
            StaticUrlSource {
                urls: vec![format!("http://{addr}/v1"), format!("http://{addr}/v2")],
                calls: Arc::clone(&calls),
            },
            dir.to_string_lossy().into_owned(),
            false,
        );

        let err = match pipe
            .download_with_policy(
                &SnapshotPath::new("bottle.tar.gz".to_string()),
                &test_mission(),
                Duration::from_secs(2),
                Duration::from_secs(2),
                4,
                Duration::from_millis(5),
            )
            .await
        {
            Ok(_) => panic!("expected 403 error after fresh URL also returned 403"),
            Err(err) => err,
        };
        assert!(matches!(
            err,
            Error::HTTPError(reqwest::StatusCode::FORBIDDEN)
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        server.await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn stops_when_max_resumes_exhausted() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // Initial request + 2 resumes (each advancing 2 bytes of a 20-byte file) -> stops after max_resumes=2.
            for idx in 0..3usize {
                let (mut socket, _) = listener.accept().await.unwrap();
                let _ = read_http_request(&mut socket).await;
                let start = idx * 2;
                let hdr = if idx == 0 {
                    "HTTP/1.1 200 OK\r\nContent-Length: 20\r\nAccept-Ranges: bytes\r\nLast-Modified: Thu, 03 Dec 2026 06:57:13 GMT\r\nConnection: close\r\n\r\n".to_string()
                } else {
                    format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-19/20\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        20 - start
                    )
                };
                socket.write_all(hdr.as_bytes()).await.unwrap();
                socket.write_all(b"ab").await.unwrap();
                drop(socket);
            }
        });

        let dir = make_temp_dir("max-resumes");
        let pipe = ByteStreamPipe::new(
            StaticUrlSource {
                urls: vec![format!("http://{addr}/slow")],
                calls: Arc::new(AtomicUsize::new(0)),
            },
            dir.to_string_lossy().into_owned(),
            false,
        );

        let err = match pipe
            .download_with_resume_policy(
                &SnapshotPath::new("slow.tar.gz".to_string()),
                &test_mission(),
                Duration::from_secs(2),
                Duration::from_secs(2),
                4,
                2,
                Duration::from_millis(5),
            )
            .await
        {
            Ok(_) => panic!("expected error when max_resumes exhausted"),
            Err(err) => err,
        };
        assert!(matches!(err, Error::Reqwest(_) | Error::PipeError(_)));
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        server.await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}
