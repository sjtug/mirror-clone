use crate::common::{Mission, SnapshotConfig, SnapshotPath};
use crate::error::Result;
use async_trait::async_trait;

#[async_trait]
pub trait SnapshotStorage<SnapshotItem>: Send + Sync + 'static {
    async fn snapshot(
        &mut self,
        mission: Mission,
        config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotItem>>;

    /// Snapshot only the specified keys when the source snapshot is incremental.
    /// Defaults to taking a full snapshot for backends that don't support point lookups.
    async fn snapshot_keys(
        &mut self,
        _keys: &[String],
        mission: Mission,
        config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotItem>> {
        self.snapshot(mission, config).await
    }

    /// Snapshot all existing objects under the specified relative key prefixes
    /// (e.g. `packages/<removed_pkg>/`) for scoped deletion during incremental runs.
    async fn snapshot_prefixes(
        &mut self,
        _prefixes: &[String],
        _mission: Mission,
        _config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotItem>> {
        Ok(vec![])
    }

    /// Whether the most recent `snapshot()` returned only an incremental subset
    /// of the source. When `true`, `SimpleDiffTransfer` skips full deletions and
    /// uses `snapshot_keys()` against the target.
    fn is_partial_snapshot(&self) -> bool {
        false
    }

    /// Relative key prefixes to prune during an incremental (`is_partial_snapshot()`)
    /// run — e.g. packages removed from upstream's compact package list.
    fn incremental_delete_prefixes(&self) -> Vec<String> {
        vec![]
    }

    /// Whether an object that vanishes upstream (HTTP 404/410) between snapshot
    /// and download may be skipped without failing the transfer.
    fn allow_missing_on_get(&self, _key: &str) -> bool {
        false
    }

    /// Maximum number of repeated checksum mismatches (`Error::ChecksumError`)
    /// that may be skipped without failing the transfer.
    ///
    /// Returning `0` (the default) treats every checksum mismatch as fatal.
    /// Returning `> 0` permits `SimpleDiffTransfer` to re-fetch a mismatched
    /// object once; if the re-fetch reproduces the exact same mismatched digest
    /// for the same method and expectation, skip the object without writing it.
    /// Exceeding this budget fails the run before deletion and state updates.
    fn max_skipped_checksum_mismatches(&self) -> usize {
        0
    }

    /// Invoked after all planned updates (and deletions, if enabled) complete
    /// with zero errors.
    async fn on_transfer_complete(&self, _dry_run: bool) -> Result<()> {
        Ok(())
    }

    fn info(&self) -> String;
}

#[async_trait]
pub trait SourceStorage<SnapshotItem, SourceItem>: Send + Sync + 'static {
    async fn get_object(&self, snapshot: &SnapshotItem, mission: &Mission) -> Result<SourceItem>;
}

#[async_trait]
pub trait TargetStorage<SnapshotItem, TargetItem>: Send + Sync + 'static {
    async fn put_object(
        &self,
        snapshot: &SnapshotItem,
        item: TargetItem,
        mission: &Mission,
    ) -> Result<()>;
    async fn delete_object(&self, snapshot: &SnapshotItem, mission: &Mission) -> Result<()>;
}

pub trait Key: Send + Sync + 'static {
    fn key(&self) -> &str;

    fn key_mut(&mut self) -> &mut String;
}

pub trait Metadata {
    fn priority(&self) -> isize {
        0
    }

    fn last_modified(&self) -> Option<u64> {
        None
    }

    fn checksum(&self) -> Option<&str> {
        None
    }

    fn checksum_method(&self) -> Option<&str> {
        None
    }
}

pub trait Diff {
    fn diff(&self, other: &Self) -> bool;
}

impl Key for SnapshotPath {
    fn key(&self) -> &str {
        &self.0
    }

    fn key_mut(&mut self) -> &mut String {
        &mut self.0
    }
}

impl Diff for SnapshotPath {
    fn diff(&self, other: &Self) -> bool {
        self.1 || other.1
    }
}

impl Metadata for SnapshotPath {}
