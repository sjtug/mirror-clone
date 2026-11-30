//! Local filesystem backend
//!
//! File backend is a target storage. This enables taking a snapshot of a
//! local file system, and transferring data to a local folder.
//!
//! File backend snapshots contains metadata (size + last modified).
//! It only accepts ByteStream.

use crate::common::{Mission, SnapshotConfig, SnapshotPath};
use crate::error::{Error, Result};
use crate::metadata::SnapshotMeta;
use crate::stream_pipe::ByteStream;
use crate::traits::{Key, Metadata, SnapshotStorage, TargetStorage};

use std::time::{Duration, UNIX_EPOCH};

use async_trait::async_trait;
use slog::info;
use structopt::StructOpt;
use walkdir::WalkDir;

fn modified_unix_secs(metadata: &std::fs::Metadata) -> u64 {
    metadata
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[derive(StructOpt, Debug)]
pub struct FileBackend {
    #[structopt(long)]
    pub base_path: String,
}

impl FileBackend {
    pub fn new(base_path: String) -> Self {
        Self { base_path }
    }
}

#[async_trait]
impl SnapshotStorage<SnapshotMeta> for FileBackend {
    async fn snapshot(
        &mut self,
        mission: Mission,
        _config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotMeta>> {
        let logger = mission.logger;
        let progress = mission.progress;

        info!(logger, "scanning local storage...");

        let base_path = self.base_path.clone();
        tokio::task::spawn_blocking(move || {
            let mut snapshot = vec![];
            let base_path = std::path::PathBuf::from(base_path).canonicalize().unwrap();
            for entry in WalkDir::new(&base_path) {
                let entry = entry.map_err(|err| {
                    Error::StorageError(format!("error while scanning file: {:?}", err))
                })?;
                let path = entry.path().to_path_buf();
                if path.is_file() {
                    let path = path.strip_prefix(&base_path).unwrap();
                    let path = path.to_str().unwrap().to_string();
                    let metadata = entry.metadata().map_err(|err| {
                        Error::StorageError(format!("file backend fails to get metadata {:?}", err))
                    })?;

                    progress.set_message(&path);
                    snapshot.push(SnapshotMeta {
                        key: path,
                        size: Some(metadata.len()),
                        last_modified: Some(modified_unix_secs(&metadata)),
                        ..Default::default()
                    });
                }
            }
            Ok::<_, Error>(snapshot)
        })
        .await
        .map_err(|err| Error::ProcessError(format!("error while scanning: {:?}", err)))?
    }

    async fn snapshot_keys(
        &mut self,
        keys: &[String],
        mission: Mission,
        _config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotMeta>> {
        let logger = mission.logger;
        let progress = mission.progress;

        info!(
            logger,
            "checking {} target keys in local storage...",
            keys.len()
        );

        let base_path = std::path::PathBuf::from(&self.base_path);
        let keys = keys.to_vec();
        tokio::task::spawn_blocking(move || {
            let mut snapshot = Vec::new();
            for key in keys {
                let full_path = base_path.join(&key);
                match std::fs::metadata(&full_path) {
                    Ok(metadata) if metadata.is_file() => {
                        progress.set_message(&key);
                        snapshot.push(SnapshotMeta {
                            key,
                            size: Some(metadata.len()),
                            last_modified: Some(modified_unix_secs(&metadata)),
                            ..Default::default()
                        });
                    }
                    Ok(_) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => {
                        return Err(Error::StorageError(format!(
                            "file backend fails to stat {}: {:?}",
                            full_path.display(),
                            err
                        )));
                    }
                }
            }
            Ok::<_, Error>(snapshot)
        })
        .await
        .map_err(|err| Error::ProcessError(format!("error while checking keys: {:?}", err)))?
    }

    async fn snapshot_prefixes(
        &mut self,
        prefixes: &[String],
        mission: Mission,
        _config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotMeta>> {
        let logger = mission.logger;
        let progress = mission.progress;

        info!(
            logger,
            "scanning {} target prefixes in local storage...",
            prefixes.len()
        );

        let base_path = std::path::PathBuf::from(&self.base_path);
        let prefixes = prefixes.to_vec();
        tokio::task::spawn_blocking(move || {
            let Ok(canonical_base) = base_path.canonicalize() else {
                return Ok::<_, Error>(Vec::new());
            };
            let mut snapshot = Vec::new();
            for prefix in prefixes {
                let trimmed = prefix.trim_end_matches('/');
                if trimmed.is_empty() {
                    continue;
                }
                let target_dir = canonical_base.join(trimmed);
                if !target_dir.exists() {
                    continue;
                }
                for entry in WalkDir::new(&target_dir) {
                    let entry = entry.map_err(|err| {
                        Error::StorageError(format!("error while scanning prefix: {:?}", err))
                    })?;
                    let path = entry.path().to_path_buf();
                    if path.is_file() {
                        let rel = path.strip_prefix(&canonical_base).unwrap();
                        let rel_str = rel.to_str().unwrap().to_string();
                        if !rel_str.starts_with(&prefix) {
                            continue;
                        }
                        let metadata = entry.metadata().map_err(|err| {
                            Error::StorageError(format!(
                                "file backend fails to get metadata {:?}",
                                err
                            ))
                        })?;
                        progress.set_message(&rel_str);
                        snapshot.push(SnapshotMeta {
                            key: rel_str,
                            size: Some(metadata.len()),
                            last_modified: Some(modified_unix_secs(&metadata)),
                            ..Default::default()
                        });
                    }
                }
            }
            Ok::<_, Error>(snapshot)
        })
        .await
        .map_err(|err| Error::ProcessError(format!("error while scanning prefixes: {:?}", err)))?
    }

    fn info(&self) -> String {
        format!("file (meta), {:?}", self)
    }
}

#[async_trait]
impl<Snapshot: Key + Metadata> TargetStorage<Snapshot, ByteStream> for FileBackend {
    async fn put_object(
        &self,
        snapshot: &Snapshot,
        byte_stream: ByteStream,
        _mission: &Mission,
    ) -> Result<()> {
        let mut object = byte_stream.object;
        let target: std::path::PathBuf = format!("{}/{}", self.base_path, snapshot.key()).into();
        let parent = target.parent().unwrap();
        tokio::fs::create_dir_all(parent).await?;
        if object.path().is_some() {
            let path = object.use_file();
            tokio::fs::rename(&path, &target).await?;
        } else {
            let bytes = object
                .take_bytes()
                .ok_or_else(|| Error::PipeError("non-file object has no bytes".to_string()))?;
            tokio::fs::write(&target, bytes).await?;
        }
        if let Some(last_modified) = snapshot.last_modified() {
            let mtime = UNIX_EPOCH + Duration::from_secs(last_modified);
            std::fs::OpenOptions::new()
                .write(true)
                .open(&target)?
                .set_modified(mtime)?;
        }
        Ok(())
    }

    async fn delete_object(&self, snapshot: &Snapshot, _mission: &Mission) -> Result<()> {
        let base = std::path::PathBuf::from(&self.base_path);
        let target = base.join(snapshot.key());
        tokio::fs::remove_file(&target).await?;
        let mut dir = target.parent();
        while let Some(parent) = dir {
            if parent == base.as_path() || !parent.starts_with(&base) {
                break;
            }
            if tokio::fs::remove_dir(parent).await.is_err() {
                break;
            }
            dir = parent.parent();
        }
        Ok(())
    }
}

#[async_trait]
impl SnapshotStorage<SnapshotPath> for FileBackend {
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
        format!("file (path), {:?}", self)
    }
}
