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

use async_trait::async_trait;
use bytes::Bytes;
use chrono::DateTime;

use crate::common::{Mission, SnapshotConfig, TransferURL};
use crate::error::{Error, Result};
use crate::traits::{Key, Metadata, SnapshotStorage, SourceStorage};
use crate::utils::{hash_string, unix_time};
use futures_util::StreamExt;
use slog::{debug, warn};
use tokio::fs::OpenOptions;
use tokio::io::{AsyncSeekExt, AsyncWriteExt, BufWriter};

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
        let transfer_url = self.source.get_object(snapshot, mission).await?;

        tokio::fs::create_dir_all(&self.buffer_path).await?;
        let path = format!(
            "{}/{}.{}.buffer",
            self.buffer_path,
            hash_string(&transfer_url.0),
            unix_time()
        );
        let logger = &mission.logger;
        let mut f = BufWriter::new(
            OpenOptions::default()
                .create(true)
                .truncate(true)
                .write(true)
                .read(true)
                .open(&path)
                .await?,
        );

        let response = mission.client.get(&transfer_url.0).send().await?;
        let status = response.status();
        if !status.is_success() {
            return Err(Error::HTTPError(status));
        }

        let mut total_bytes: u64 = 0;
        let content_length = response.content_length();
        let snapshot_modified_at = snapshot.last_modified();
        let http_modified_at = response
            .headers()
            .get(reqwest::header::LAST_MODIFIED)
            .map(|x| x.as_bytes())
            .and_then(|x| std::str::from_utf8(x).ok())
            .and_then(|header| DateTime::parse_from_rfc2822(header).ok())
            .map(|x| x.timestamp() as u64);

        let modified_at = if self.use_snapshot_last_modified {
            snapshot_modified_at
        } else {
            http_modified_at
        };

        let modified_at =
            modified_at.ok_or_else(|| Error::PipeError("no modified time".to_string()))?;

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

        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .map(|x| x.as_bytes())
            .and_then(|x| std::str::from_utf8(x).ok())
            .map(|x| x.to_string());

        debug!(logger, "download: {} {:?}", transfer_url.0, content_length);

        let mut stream = response.bytes_stream();
        while let Some(content) = stream.next().await {
            let content = content?;
            f.write_all(&content).await?;
            total_bytes += content.len() as u64;
        }

        if let Some(content_length) = content_length
            && total_bytes != content_length
        {
            return Err(Error::PipeError(format!(
                "content length mismatch: {}/{}",
                total_bytes, content_length
            )));
        }

        f.flush().await?;
        let mut f = f.into_inner();

        f.seek(std::io::SeekFrom::Start(0)).await?;

        // TODO: check snapshot http modified_at consistency
        Ok(ByteStream {
            object: ByteObject::LocalFile {
                file: Some(f),
                path: Some(path.into()),
            },
            length: total_bytes,
            modified_at,
            content_type,
        })
    }
}
