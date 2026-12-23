//! Simple Diff Transfer
//!
//! Simple Diff Transfer simply takes snapshots of source and target,
//! compare them, and generate a transfer plan. The plan is constructed
//! as follows:
//!
//! 1. Snapshot object not in source but in target, delete
//! 2. Snapshot object not in target but in source, add
//! 3. Snapshot object in both source and target but different, update
//!
//! Then, it will concurrently transfer the objects between two endpoints.
//! The snapshot object should support `Metadata` trait, and simple diff
//! transfer will transfer them from highest priority to lowest priority.
//!
//! All planned updates are attempted. If any update fails, the transfer returns an
//! error and skips deletion so a retry cannot remove old objects before their
//! replacements are available. Delete failures likewise make the transfer fail.

use futures_util::{StreamExt, stream};
use indicatif::{MultiProgress, ProgressBar};
use reqwest::ClientBuilder;

use crate::common::{Mission, SnapshotConfig};
use crate::error::{Error, Result};
use crate::timeout::{TryTimeoutExt, TryTimeoutFutureExt};
use crate::traits::{Diff, Key, Metadata, SnapshotStorage, SourceStorage, TargetStorage};
use crate::utils::{create_logger, spinner};

use iter_set::{Inclusion, classify_by};
use rand::prelude::*;
use slog::{debug, info, o, warn};

use std::sync::Arc;
use std::time::Duration;

enum PlanType {
    Update,
    Delete,
}

enum TransferOutcome {
    Done,
    SkippedChecksumMismatch,
    Failed,
}

#[derive(Debug, Copy, Clone)]
pub struct SimpleDiffTransferConfig {
    pub progress: bool,
    pub concurrent_transfer: usize,
    pub no_delete: bool,
    pub dry_run: bool,
    pub snapshot_config: SnapshotConfig,
    pub print_plan: usize,
    pub force_all: bool,
}

pub struct SimpleDiffTransfer<Snapshot, Source, Target, Item>
where
    Snapshot: Diff + Key + Metadata,
    Source: SourceStorage<Snapshot, Item> + SnapshotStorage<Snapshot>,
    Target: TargetStorage<Snapshot, Item> + SnapshotStorage<Snapshot>,
{
    source: Source,
    target: Target,
    config: SimpleDiffTransferConfig,
    _phantom: std::marker::PhantomData<(Item, Snapshot)>,
}

impl<Snapshot, Source, Target, Item> SimpleDiffTransfer<Snapshot, Source, Target, Item>
where
    Snapshot: Diff + Key + Metadata,
    Source: SourceStorage<Snapshot, Item> + SnapshotStorage<Snapshot>,
    Target: TargetStorage<Snapshot, Item> + SnapshotStorage<Snapshot>,
{
    pub fn new(source: Source, target: Target, config: SimpleDiffTransferConfig) -> Self {
        Self {
            source,
            target,
            config,
            _phantom: std::marker::PhantomData,
        }
    }

    fn debug_snapshot(logger: slog::Logger, snapshot: &[Snapshot]) {
        let mut selected: Vec<_> = snapshot
            .choose_multiple(&mut rand::thread_rng(), 50)
            .collect();
        selected.sort_by(|a, b| a.key().cmp(b.key()));
        for item in selected {
            debug!(logger, "{}", item.key());
        }
    }

    pub async fn transfer(mut self) -> Result<()> {
        let logger = create_logger();
        let client = ClientBuilder::new()
            .user_agent(crate::utils::user_agent())
            .connect_timeout(Duration::from_secs(10))
            .http2_adaptive_window(true)
            .build()?;
        info!(logger, "using simple diff transfer"; "config" => format!("{:?}", self.config));
        info!(logger, "begin transfer"; "source" => self.source.info(), "target" => self.target.info());

        info!(logger, "taking snapshot...");

        let all_progress = MultiProgress::new();
        let source_progress = all_progress.add(ProgressBar::new(0));
        source_progress.set_style(spinner());
        source_progress.set_prefix("[source]");
        let target_progress = all_progress.add(ProgressBar::new(0));
        target_progress.set_style(spinner());
        target_progress.set_prefix("[target]");

        let source_mission = Mission {
            client: client.clone(),
            progress: source_progress,
            logger: logger.new(o!("task" => "snapshot.source")),
        };

        let target_mission = Mission {
            client: client.clone(),
            progress: target_progress,
            logger: logger.new(o!("task" => "snapshot.target")),
        };

        let config_progress = self.config.progress;

        let handle = tokio::task::spawn_blocking(move || {
            if config_progress {
                all_progress.join().unwrap()
            }
        });

        let source_snapshot = self
            .source
            .snapshot(source_mission, &self.config.snapshot_config)
            .await?;

        let is_partial = self.source.is_partial_snapshot();
        let delete_prefixes = if is_partial && !self.config.no_delete {
            self.source.incremental_delete_prefixes()
        } else {
            vec![]
        };
        if is_partial {
            info!(
                logger,
                "source returned partial incremental snapshot ({} objects, {} deletion prefixes); scanning only matching target keys",
                source_snapshot.len(),
                delete_prefixes.len()
            );
        }

        let target_snapshot = if is_partial {
            let mut source_keys: Vec<String> =
                source_snapshot.iter().map(|s| s.key().to_owned()).collect();
            source_keys.sort();
            source_keys.dedup();
            let mut target_items = self
                .target
                .snapshot_keys(&source_keys, target_mission, &self.config.snapshot_config)
                .await?;
            if !delete_prefixes.is_empty() {
                let delete_mission = Mission {
                    client: client.clone(),
                    progress: ProgressBar::hidden(),
                    logger: logger.new(o!("task" => "snapshot.target.delete_prefixes")),
                };
                let prefix_items = self
                    .target
                    .snapshot_prefixes(
                        &delete_prefixes,
                        delete_mission,
                        &self.config.snapshot_config,
                    )
                    .await?;
                target_items.extend(
                    prefix_items
                        .into_iter()
                        .filter(|item| delete_prefixes.iter().any(|p| item.key().starts_with(p))),
                );
            }
            target_items
        } else {
            self.target
                .snapshot(target_mission, &self.config.snapshot_config)
                .await?
        };

        handle.await.ok();

        Self::debug_snapshot(logger.clone(), &source_snapshot);
        Self::debug_snapshot(logger.clone(), &target_snapshot);

        info!(logger, "mirror in progress...");

        let progress = if self.config.progress {
            ProgressBar::new(source_snapshot.len() as u64)
        } else {
            ProgressBar::hidden()
        };
        progress.set_style(crate::utils::bar());
        progress.set_prefix("mirror");

        let source_mission = Arc::new(Mission {
            client: client.clone(),
            progress: ProgressBar::hidden(),
            logger: logger.new(o!("task" => "mirror.source")),
        });

        let target_mission = Arc::new(Mission {
            client: client.clone(),
            progress: ProgressBar::hidden(),
            logger: logger.new(o!("task" => "mirror.target")),
        });

        info!(logger, "generating transfer plan...");

        let source_count = source_snapshot.len();

        let source_sort = tokio::task::spawn_blocking(move || {
            let mut source_snapshot: Vec<Snapshot> = source_snapshot;
            source_snapshot.sort_by(|a, b| a.key().cmp(b.key()));
            source_snapshot.dedup_by(|a, b| a.key().eq(b.key()));
            source_snapshot
        });

        let target_count = target_snapshot.len();

        let target_sort = tokio::task::spawn_blocking(move || {
            let mut target_snapshot: Vec<Snapshot> = target_snapshot;
            target_snapshot.sort_by(|a, b| a.key().cmp(b.key()));
            target_snapshot.dedup_by(|a, b| a.key().eq(b.key()));
            target_snapshot
        });

        let (source_snapshot, target_snapshot) = tokio::join!(source_sort, target_sort);

        let source_snapshot = source_snapshot
            .map_err(|err| Error::ProcessError(format!("error while sorting: {:?}", err)))?;
        let mut target_snapshot = target_snapshot
            .map_err(|err| Error::ProcessError(format!("error while sorting: {:?}", err)))?;

        if source_count != source_snapshot.len() {
            warn!(
                logger,
                "source: {} duplicated items",
                source_count - source_snapshot.len()
            );
        }

        if target_count != target_snapshot.len() {
            warn!(
                logger,
                "target: {} duplicated items",
                target_count - target_snapshot.len()
            );
        }

        if self.config.force_all {
            info!(logger, "force transfer all objects");
            target_snapshot = vec![];
        }

        info!(
            logger,
            "source {} objects -> target {} objects",
            source_snapshot.len(),
            target_snapshot.len()
        );

        let mut updates = vec![];
        let mut deletions = vec![];

        let mut max_info = 0;
        for result in classify_by(source_snapshot, target_snapshot, |a, b| {
            a.key().cmp(b.key())
        }) {
            match result {
                Inclusion::Left(source) => {
                    if max_info < self.config.print_plan {
                        info!(logger, "+ {:?}", source.key());
                        max_info += 1;
                    }
                    updates.push(source);
                }
                Inclusion::Both(l, r) => {
                    if l.diff(&r) {
                        if max_info < self.config.print_plan {
                            info!(logger, "= {:?}", l.key());
                            max_info += 1;
                        }
                        updates.push(l);
                    }
                }
                Inclusion::Right(target) => {
                    if max_info < self.config.print_plan {
                        info!(logger, "- {:?}", target.key());
                        max_info += 1;
                    }
                    deletions.push(target);
                }
            }
        }

        if is_partial {
            if delete_prefixes.is_empty() {
                deletions.clear();
            } else {
                deletions.retain(|d| delete_prefixes.iter().any(|p| d.key().starts_with(p)));
            }
        }

        // sort plan by priority
        updates.sort_by_key(|snapshot| -snapshot.priority());
        deletions.sort_by_key(|snapshot| -snapshot.priority());

        info!(
            logger,
            "update {} objects, delete {} objects",
            updates.len(),
            deletions.len()
        );

        if self.config.dry_run {
            self.source.on_transfer_complete(true).await?;
            return Ok(());
        }

        info!(logger, "updating objects");

        let source = Arc::new(self.source);
        let target = Arc::new(self.target);
        let max_checksum_skips = source.max_skipped_checksum_mismatches();

        progress.set_length(updates.len() as u64);
        progress.set_position(0);

        let map_snapshot = |snapshot: Snapshot, plan: PlanType| {
            progress.set_message(snapshot.key());
            let source = source.clone();
            let target = target.clone();
            let source_mission = source_mission.clone();
            let target_mission = target_mission.clone();

            async move {
                match plan {
                    PlanType::Update => {
                        let source_object = match source
                            .get_object(&snapshot, &source_mission)
                            .await
                        {
                            Ok(source_object) => source_object,
                            Err(Error::HTTPError(status))
                                if matches!(
                                    status,
                                    reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::GONE
                                ) && source.allow_missing_on_get(snapshot.key()) =>
                            {
                                warn!(
                                    target_mission.logger,
                                    "skipping vanished upstream object {} ({})",
                                    snapshot.key(),
                                    status
                                );
                                return TransferOutcome::Done;
                            }
                            Err(Error::ChecksumError {
                                method,
                                expected,
                                got,
                            }) if max_checksum_skips > 0 => {
                                warn!(
                                    target_mission.logger,
                                    "checksum mismatch for {} ({}: expected {}, got {}); re-fetching once to verify upstream discrepancy",
                                    snapshot.key(),
                                    method,
                                    expected,
                                    got
                                );
                                match source.get_object(&snapshot, &source_mission).await {
                                    Ok(retry_object) => retry_object,
                                    Err(Error::ChecksumError {
                                        method: retry_method,
                                        expected: retry_expected,
                                        got: retry_got,
                                    }) if retry_method == method
                                        && retry_expected == expected
                                        && retry_got == got =>
                                    {
                                        warn!(
                                            target_mission.logger,
                                            "repeated checksum mismatch for {} ({}: expected {}, got {}); skipping without writing",
                                            snapshot.key(),
                                            retry_method,
                                            retry_expected,
                                            retry_got
                                        );
                                        return TransferOutcome::SkippedChecksumMismatch;
                                    }
                                    // Once a checksum has failed, a missing or failed
                                    // re-fetch is not confirmation of the same digest.
                                    Err(retry_err) => {
                                        warn!(
                                            target_mission.logger,
                                            "checksum mismatch retry failed for {} (initial got {}, retry err {:?})",
                                            snapshot.key(),
                                            got,
                                            retry_err
                                        );
                                        return TransferOutcome::Failed;
                                    }
                                }
                            }
                            Err(err) => {
                                warn!(
                                    target_mission.logger,
                                    "error while get {}: {:?}",
                                    snapshot.key(),
                                    err
                                );
                                return TransferOutcome::Failed;
                            }
                        };
                        if let Err(err) = target
                            .put_object(&snapshot, source_object, &target_mission)
                            .await
                        {
                            warn!(
                                target_mission.logger,
                                "error while put {}: {:?}",
                                snapshot.key(),
                                err
                            );
                            return TransferOutcome::Failed;
                        }
                    }
                    PlanType::Delete => {
                        if let Err(err) = target
                            .delete_object(&snapshot, &target_mission)
                            .timeout(Duration::from_secs(60))
                            .await
                            .into_result()
                        {
                            warn!(
                                target_mission.logger,
                                "error while delete {}: {:?}",
                                snapshot.key(),
                                err
                            );
                            return TransferOutcome::Failed;
                        }
                    }
                }

                TransferOutcome::Done
            }
        };

        let update_count = updates.len();
        let mut results = stream::iter(
            updates
                .into_iter()
                .map(|plan| map_snapshot(plan, PlanType::Update)),
        )
        .buffer_unordered(self.config.concurrent_transfer);
        let mut failed_updates = 0;
        let mut skipped_checksum_mismatches = 0;

        while let Some(outcome) = results.next().await {
            match outcome {
                TransferOutcome::Done => {}
                TransferOutcome::SkippedChecksumMismatch => {
                    skipped_checksum_mismatches += 1;
                }
                TransferOutcome::Failed => {
                    failed_updates += 1;
                }
            }
            progress.inc(1);
        }

        if skipped_checksum_mismatches > max_checksum_skips {
            warn!(
                logger,
                "{} confirmed checksum mismatch(es) exceeded skip limit ({}); failing transfer and skipping deletion",
                skipped_checksum_mismatches,
                max_checksum_skips
            );
            failed_updates += skipped_checksum_mismatches;
        } else if skipped_checksum_mismatches > 0 {
            warn!(
                logger,
                "skipped {} object(s) with repeated checksum mismatch (limit {})",
                skipped_checksum_mismatches,
                max_checksum_skips
            );
        }

        if failed_updates > 0 {
            warn!(
                logger,
                "{} of {} updates failed; skipping deletion", failed_updates, update_count
            );
            return Err(Error::TransferError {
                operation: "update",
                failed: failed_updates,
                attempted: update_count,
            });
        }

        if !self.config.no_delete && (!is_partial || !delete_prefixes.is_empty()) {
            info!(logger, "deleting objects");

            let deletion_count = deletions.len();
            progress.set_length(deletion_count as u64);
            progress.set_position(0);

            let mut results = stream::iter(
                deletions
                    .into_iter()
                    .map(|plan| map_snapshot(plan, PlanType::Delete)),
            )
            .buffer_unordered(self.config.concurrent_transfer);
            let mut failed_deletions = 0;

            while let Some(outcome) = results.next().await {
                if matches!(outcome, TransferOutcome::Failed) {
                    failed_deletions += 1;
                }
                progress.inc(1);
            }

            if failed_deletions > 0 {
                return Err(Error::TransferError {
                    operation: "delete",
                    failed: failed_deletions,
                    attempted: deletion_count,
                });
            }
        }

        source.on_transfer_complete(false).await?;

        info!(logger, "transfer complete");

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::SnapshotPath;
    use crate::traits::{SnapshotStorage, SourceStorage, TargetStorage};
    use async_trait::async_trait;
    use std::sync::{Arc, Mutex};

    struct FailingSource;

    #[async_trait]
    impl SnapshotStorage<SnapshotPath> for FailingSource {
        async fn snapshot(
            &mut self,
            _mission: Mission,
            _config: &SnapshotConfig,
        ) -> Result<Vec<SnapshotPath>> {
            Ok(vec![SnapshotPath::new("new".to_string())])
        }

        fn info(&self) -> String {
            "failing source".to_string()
        }
    }

    #[async_trait]
    impl SourceStorage<SnapshotPath, ()> for FailingSource {
        async fn get_object(&self, _snapshot: &SnapshotPath, _mission: &Mission) -> Result<()> {
            Err(Error::PipeError("expected update failure".to_string()))
        }
    }

    struct RecordingTarget {
        deleted: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl SnapshotStorage<SnapshotPath> for RecordingTarget {
        async fn snapshot(
            &mut self,
            _mission: Mission,
            _config: &SnapshotConfig,
        ) -> Result<Vec<SnapshotPath>> {
            Ok(vec![SnapshotPath::new("stale".to_string())])
        }

        fn info(&self) -> String {
            "recording target".to_string()
        }
    }

    #[async_trait]
    impl TargetStorage<SnapshotPath, ()> for RecordingTarget {
        async fn put_object(
            &self,
            _snapshot: &SnapshotPath,
            _item: (),
            _mission: &Mission,
        ) -> Result<()> {
            Ok(())
        }

        async fn delete_object(&self, snapshot: &SnapshotPath, _mission: &Mission) -> Result<()> {
            self.deleted
                .lock()
                .unwrap()
                .push(snapshot.key().to_string());
            Ok(())
        }
    }

    #[tokio::test]
    async fn failed_update_fails_transfer_and_skips_deletion() {
        let deleted = Arc::new(Mutex::new(vec![]));
        let transfer = SimpleDiffTransfer::new(
            FailingSource,
            RecordingTarget {
                deleted: deleted.clone(),
            },
            SimpleDiffTransferConfig {
                progress: false,
                concurrent_transfer: 2,
                no_delete: false,
                dry_run: false,
                snapshot_config: SnapshotConfig {
                    concurrent_resolve: 1,
                },
                print_plan: 0,
                force_all: false,
            },
        );

        let result = transfer.transfer().await;
        assert!(matches!(
            result,
            Err(Error::TransferError {
                operation: "update",
                failed: 1,
                attempted: 1,
            })
        ));
        assert!(
            deleted.lock().unwrap().is_empty(),
            "deletions must be skipped after an update failure"
        );
    }

    struct PartialSource {
        keys: Vec<String>,
        completed: Arc<Mutex<Vec<bool>>>,
    }

    #[async_trait]
    impl SnapshotStorage<SnapshotPath> for PartialSource {
        async fn snapshot(
            &mut self,
            _mission: Mission,
            _config: &SnapshotConfig,
        ) -> Result<Vec<SnapshotPath>> {
            Ok(self.keys.iter().cloned().map(SnapshotPath::new).collect())
        }

        fn is_partial_snapshot(&self) -> bool {
            true
        }

        async fn on_transfer_complete(&self, dry_run: bool) -> Result<()> {
            self.completed.lock().unwrap().push(dry_run);
            Ok(())
        }

        fn info(&self) -> String {
            "partial source".to_string()
        }
    }

    #[async_trait]
    impl SourceStorage<SnapshotPath, ()> for PartialSource {
        async fn get_object(&self, _snapshot: &SnapshotPath, _mission: &Mission) -> Result<()> {
            Ok(())
        }
    }

    struct ScopedTarget {
        existing: Vec<String>,
        full_snapshot_called: Arc<Mutex<bool>>,
        queried_keys: Arc<Mutex<Vec<String>>>,
        put: Arc<Mutex<Vec<String>>>,
        deleted: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl SnapshotStorage<SnapshotPath> for ScopedTarget {
        async fn snapshot(
            &mut self,
            _mission: Mission,
            _config: &SnapshotConfig,
        ) -> Result<Vec<SnapshotPath>> {
            *self.full_snapshot_called.lock().unwrap() = true;
            Ok(self
                .existing
                .iter()
                .cloned()
                .map(SnapshotPath::new)
                .collect())
        }

        async fn snapshot_keys(
            &mut self,
            keys: &[String],
            _mission: Mission,
            _config: &SnapshotConfig,
        ) -> Result<Vec<SnapshotPath>> {
            *self.queried_keys.lock().unwrap() = keys.to_vec();
            Ok(self
                .existing
                .iter()
                .filter(|k| keys.contains(*k))
                .cloned()
                .map(SnapshotPath::new)
                .collect())
        }

        fn info(&self) -> String {
            "scoped target".to_string()
        }
    }

    #[async_trait]
    impl TargetStorage<SnapshotPath, ()> for ScopedTarget {
        async fn put_object(
            &self,
            snapshot: &SnapshotPath,
            _item: (),
            _mission: &Mission,
        ) -> Result<()> {
            self.put.lock().unwrap().push(snapshot.key().to_string());
            Ok(())
        }

        async fn delete_object(&self, snapshot: &SnapshotPath, _mission: &Mission) -> Result<()> {
            self.deleted
                .lock()
                .unwrap()
                .push(snapshot.key().to_string());
            Ok(())
        }
    }

    #[tokio::test]
    async fn partial_snapshot_uses_scoped_target_scan_and_never_deletes() {
        let completed = Arc::new(Mutex::new(vec![]));
        let full_snapshot_called = Arc::new(Mutex::new(false));
        let queried_keys = Arc::new(Mutex::new(vec![]));
        let put = Arc::new(Mutex::new(vec![]));
        let deleted = Arc::new(Mutex::new(vec![]));

        let transfer = SimpleDiffTransfer::new(
            PartialSource {
                keys: vec!["existing".to_string(), "new".to_string()],
                completed: completed.clone(),
            },
            ScopedTarget {
                existing: vec!["existing".to_string(), "unrelated_keep".to_string()],
                full_snapshot_called: full_snapshot_called.clone(),
                queried_keys: queried_keys.clone(),
                put: put.clone(),
                deleted: deleted.clone(),
            },
            SimpleDiffTransferConfig {
                progress: false,
                concurrent_transfer: 2,
                no_delete: false,
                dry_run: false,
                snapshot_config: SnapshotConfig {
                    concurrent_resolve: 1,
                },
                print_plan: 0,
                force_all: false,
            },
        );

        transfer.transfer().await.unwrap();
        assert!(!*full_snapshot_called.lock().unwrap());
        assert_eq!(
            *queried_keys.lock().unwrap(),
            vec!["existing".to_string(), "new".to_string()]
        );
        assert_eq!(*put.lock().unwrap(), vec!["new".to_string()]);
        assert!(deleted.lock().unwrap().is_empty());
        assert_eq!(*completed.lock().unwrap(), vec![false]);
    }

    struct VanishingSource {
        keys: Vec<String>,
        vanished: Vec<String>,
        allow_prefix: &'static str,
    }

    #[async_trait]
    impl SnapshotStorage<SnapshotPath> for VanishingSource {
        async fn snapshot(
            &mut self,
            _mission: Mission,
            _config: &SnapshotConfig,
        ) -> Result<Vec<SnapshotPath>> {
            Ok(self.keys.iter().cloned().map(SnapshotPath::new).collect())
        }

        fn is_partial_snapshot(&self) -> bool {
            true
        }

        fn allow_missing_on_get(&self, key: &str) -> bool {
            key.starts_with(self.allow_prefix)
        }

        fn info(&self) -> String {
            "vanishing source".to_string()
        }
    }

    #[async_trait]
    impl SourceStorage<SnapshotPath, ()> for VanishingSource {
        async fn get_object(&self, snapshot: &SnapshotPath, _mission: &Mission) -> Result<()> {
            if self.vanished.iter().any(|k| k == snapshot.key()) {
                Err(Error::HTTPError(reqwest::StatusCode::NOT_FOUND))
            } else {
                Ok(())
            }
        }
    }

    #[tokio::test]
    async fn skips_vanished_404_only_when_allowed_by_source() {
        let put = Arc::new(Mutex::new(vec![]));
        let transfer = SimpleDiffTransfer::new(
            VanishingSource {
                keys: vec!["deltas/aa/0".to_string(), "objects/bb/ok".to_string()],
                vanished: vec!["deltas/aa/0".to_string()],
                allow_prefix: "deltas/",
            },
            ScopedTarget {
                existing: vec![],
                full_snapshot_called: Arc::new(Mutex::new(false)),
                queried_keys: Arc::new(Mutex::new(vec![])),
                put: put.clone(),
                deleted: Arc::new(Mutex::new(vec![])),
            },
            SimpleDiffTransferConfig {
                progress: false,
                concurrent_transfer: 2,
                no_delete: true,
                dry_run: false,
                snapshot_config: SnapshotConfig {
                    concurrent_resolve: 1,
                },
                print_plan: 0,
                force_all: false,
            },
        );
        transfer.transfer().await.unwrap();
        assert_eq!(*put.lock().unwrap(), vec!["objects/bb/ok".to_string()]);

        // A vanished object outside allow_prefix must still fail the transfer.
        let transfer_fail = SimpleDiffTransfer::new(
            VanishingSource {
                keys: vec!["objects/bb/missing".to_string()],
                vanished: vec!["objects/bb/missing".to_string()],
                allow_prefix: "deltas/",
            },
            ScopedTarget {
                existing: vec![],
                full_snapshot_called: Arc::new(Mutex::new(false)),
                queried_keys: Arc::new(Mutex::new(vec![])),
                put: Arc::new(Mutex::new(vec![])),
                deleted: Arc::new(Mutex::new(vec![])),
            },
            SimpleDiffTransferConfig {
                progress: false,
                concurrent_transfer: 2,
                no_delete: true,
                dry_run: false,
                snapshot_config: SnapshotConfig {
                    concurrent_resolve: 1,
                },
                print_plan: 0,
                force_all: false,
            },
        );
        assert!(matches!(
            transfer_fail.transfer().await,
            Err(Error::TransferError {
                operation: "update",
                failed: 1,
                attempted: 1,
            })
        ));
    }

    struct ChecksumTestSource {
        keys: Vec<String>,
        responses: std::collections::HashMap<String, Vec<std::result::Result<(), String>>>,
        max_skips: usize,
        completed: Arc<Mutex<Vec<bool>>>,
        get_calls: Arc<Mutex<std::collections::HashMap<String, usize>>>,
    }

    #[async_trait]
    impl SnapshotStorage<SnapshotPath> for ChecksumTestSource {
        async fn snapshot(
            &mut self,
            _mission: Mission,
            _config: &SnapshotConfig,
        ) -> Result<Vec<SnapshotPath>> {
            Ok(self.keys.iter().cloned().map(SnapshotPath::new).collect())
        }

        fn max_skipped_checksum_mismatches(&self) -> usize {
            self.max_skips
        }

        async fn on_transfer_complete(&self, dry_run: bool) -> Result<()> {
            self.completed.lock().unwrap().push(dry_run);
            Ok(())
        }

        fn info(&self) -> String {
            "checksum test source".to_string()
        }
    }

    #[async_trait]
    impl SourceStorage<SnapshotPath, ()> for ChecksumTestSource {
        async fn get_object(&self, snapshot: &SnapshotPath, _mission: &Mission) -> Result<()> {
            let key = snapshot.key().to_string();
            let mut calls = self.get_calls.lock().unwrap();
            let call_idx = *calls.get(&key).unwrap_or(&0);
            calls.insert(key.clone(), call_idx + 1);
            drop(calls);

            let seq = self
                .responses
                .get(&key)
                .expect("missing test response sequence");
            match &seq[call_idx.min(seq.len() - 1)] {
                Ok(()) => Ok(()),
                Err(got) => Err(Error::ChecksumError {
                    method: "sha256".to_string(),
                    expected: "expected_sha".to_string(),
                    got: got.clone(),
                }),
            }
        }
    }

    #[tokio::test]
    async fn checksum_mismatch_recheck_policy() {
        let make_cfg = || SimpleDiffTransferConfig {
            progress: false,
            concurrent_transfer: 2,
            no_delete: false,
            dry_run: false,
            snapshot_config: SnapshotConfig {
                concurrent_resolve: 1,
            },
            print_plan: 0,
            force_all: false,
        };

        // 1. Deterministic mismatch within cap + transient mismatch recovering on retry.
        let mut responses = std::collections::HashMap::new();
        responses.insert("ok".to_string(), vec![Ok(())]);
        responses.insert(
            "transient".to_string(),
            vec![Err("glitch".to_string()), Ok(())],
        );
        responses.insert(
            "upstream_bad".to_string(),
            vec![Err("bad_fixed".to_string()), Err("bad_fixed".to_string())],
        );
        let put = Arc::new(Mutex::new(vec![]));
        let deleted = Arc::new(Mutex::new(vec![]));
        let completed = Arc::new(Mutex::new(vec![]));
        let get_calls = Arc::new(Mutex::new(std::collections::HashMap::new()));
        let transfer = SimpleDiffTransfer::new(
            ChecksumTestSource {
                keys: vec![
                    "ok".to_string(),
                    "transient".to_string(),
                    "upstream_bad".to_string(),
                ],
                responses,
                max_skips: 1,
                completed: completed.clone(),
                get_calls: get_calls.clone(),
            },
            ScopedTarget {
                existing: vec!["obsolete".to_string()],
                full_snapshot_called: Arc::new(Mutex::new(false)),
                queried_keys: Arc::new(Mutex::new(vec![])),
                put: put.clone(),
                deleted: deleted.clone(),
            },
            make_cfg(),
        );
        transfer.transfer().await.unwrap();
        let mut written = put.lock().unwrap().clone();
        written.sort();
        assert_eq!(written, vec!["ok".to_string(), "transient".to_string()]);
        assert_eq!(*deleted.lock().unwrap(), vec!["obsolete".to_string()]);
        assert_eq!(*completed.lock().unwrap(), vec![false]);
        assert_eq!(get_calls.lock().unwrap().get("upstream_bad"), Some(&2));
        assert_eq!(get_calls.lock().unwrap().get("transient"), Some(&2));

        // 2. Non-deterministic mismatch (different got digest on re-fetch) must fail.
        let mut responses = std::collections::HashMap::new();
        responses.insert(
            "flaky".to_string(),
            vec![Err("bad_1".to_string()), Err("bad_2".to_string())],
        );
        let deleted = Arc::new(Mutex::new(vec![]));
        let completed = Arc::new(Mutex::new(vec![]));
        let transfer = SimpleDiffTransfer::new(
            ChecksumTestSource {
                keys: vec!["flaky".to_string()],
                responses,
                max_skips: 5,
                completed: completed.clone(),
                get_calls: Arc::new(Mutex::new(std::collections::HashMap::new())),
            },
            ScopedTarget {
                existing: vec!["obsolete".to_string()],
                full_snapshot_called: Arc::new(Mutex::new(false)),
                queried_keys: Arc::new(Mutex::new(vec![])),
                put: Arc::new(Mutex::new(vec![])),
                deleted: deleted.clone(),
            },
            make_cfg(),
        );
        assert!(matches!(
            transfer.transfer().await,
            Err(Error::TransferError {
                operation: "update",
                failed: 1,
                attempted: 1,
            })
        ));
        assert!(deleted.lock().unwrap().is_empty());
        assert!(completed.lock().unwrap().is_empty());

        // 3. Confirmed mismatches exceeding cap must fail and skip deletions.
        let mut responses = std::collections::HashMap::new();
        responses.insert(
            "bad_a".to_string(),
            vec![Err("hash_a".to_string()), Err("hash_a".to_string())],
        );
        responses.insert(
            "bad_b".to_string(),
            vec![Err("hash_b".to_string()), Err("hash_b".to_string())],
        );
        let deleted = Arc::new(Mutex::new(vec![]));
        let completed = Arc::new(Mutex::new(vec![]));
        let transfer = SimpleDiffTransfer::new(
            ChecksumTestSource {
                keys: vec!["bad_a".to_string(), "bad_b".to_string()],
                responses,
                max_skips: 1,
                completed: completed.clone(),
                get_calls: Arc::new(Mutex::new(std::collections::HashMap::new())),
            },
            ScopedTarget {
                existing: vec!["obsolete".to_string()],
                full_snapshot_called: Arc::new(Mutex::new(false)),
                queried_keys: Arc::new(Mutex::new(vec![])),
                put: Arc::new(Mutex::new(vec![])),
                deleted: deleted.clone(),
            },
            make_cfg(),
        );
        assert!(matches!(
            transfer.transfer().await,
            Err(Error::TransferError {
                operation: "update",
                failed: 2,
                attempted: 2,
            })
        ));
        assert!(deleted.lock().unwrap().is_empty());
        assert!(completed.lock().unwrap().is_empty());

        // 4. Cap 0 fails immediately without re-fetching.
        let mut responses = std::collections::HashMap::new();
        responses.insert("strict".to_string(), vec![Err("hash_s".to_string())]);
        let get_calls = Arc::new(Mutex::new(std::collections::HashMap::new()));
        let transfer = SimpleDiffTransfer::new(
            ChecksumTestSource {
                keys: vec!["strict".to_string()],
                responses,
                max_skips: 0,
                completed: Arc::new(Mutex::new(vec![])),
                get_calls: get_calls.clone(),
            },
            ScopedTarget {
                existing: vec![],
                full_snapshot_called: Arc::new(Mutex::new(false)),
                queried_keys: Arc::new(Mutex::new(vec![])),
                put: Arc::new(Mutex::new(vec![])),
                deleted: Arc::new(Mutex::new(vec![])),
            },
            make_cfg(),
        );
        assert!(transfer.transfer().await.is_err());
        assert_eq!(get_calls.lock().unwrap().get("strict"), Some(&1));
    }
}
