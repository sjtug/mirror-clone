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
                        let source_object =
                            match source.get_object(&snapshot, &source_mission).await {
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
                                    return Ok(());
                                }
                                Err(err) => {
                                    warn!(
                                        target_mission.logger,
                                        "error while get {}: {:?}",
                                        snapshot.key(),
                                        err
                                    );
                                    return Err(err);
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
                            return Err(err);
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
                            return Err(err);
                        }
                    }
                }

                Ok(())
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

        while let Some(result) = results.next().await {
            if result.is_err() {
                failed_updates += 1;
            }
            progress.inc(1);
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

            while let Some(result) = results.next().await {
                if result.is_err() {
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
        // This test is the only transfer test that mutates this process-wide value,
        // and it leaves the value installed for the rest of the test process.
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
}
