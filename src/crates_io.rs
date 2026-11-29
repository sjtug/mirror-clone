//! crates.io Source
//!
//! Synchronizes `.crate` artifacts from `https://static.crates.io/crates` using
//! `rust-lang/crates.io-index`. Supports:
//! - Full zip mode (`--zip-master`, default) or persistent bare git mirror mode
//!   (`--index-git-dir`, updating via `git fetch --force` and diffing commits).
//! - Optional incremental sync (`--state-file`) that emits only newly published
//!   `(crate, vers)` artifacts (`is_partial_snapshot() == true`) with automatic
//!   fallback on `crates.io-index` history squashes and periodic full
//!   reconciliation (`--full-sync-interval-days`).

use std::collections::HashSet;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::Utc;
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use slog::{Logger, info, warn};
use structopt::StructOpt;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

use crate::common::{Mission, SnapshotConfig, TransferURL};
use crate::error::{Error, Result};
use crate::metadata::SnapshotMeta;
use crate::traits::{SnapshotStorage, SourceStorage};

const STATE_VERSION: u32 = 1;

#[derive(Deserialize, Debug)]
pub struct CratesIoPackage {
    name: String,
    vers: String,
    cksum: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CratesSyncState {
    version: u32,
    last_sync_unix: i64,
    last_full_sync_unix: i64,
    last_index_commit: Option<String>,
    synced_keys: HashSet<String>,
}

#[derive(Debug, Clone, StructOpt)]
pub struct CratesIo {
    #[structopt(
        long,
        default_value = "https://github.com/rust-lang/crates.io-index/archive/master.zip",
        help = "URL of crates.io-index master.zip (used when --index-git-dir is not set)"
    )]
    pub zip_master: String,
    #[structopt(
        long,
        default_value = "https://static.crates.io/crates",
        help = "Base URL for downloading .crate artifacts"
    )]
    pub crates_base: String,
    #[structopt(
        long,
        help = "Path to persistent incremental sync state file (gzipped JSON)"
    )]
    pub state_file: Option<PathBuf>,
    #[structopt(
        long,
        help = "Optional persistent bare git mirror directory for crates.io-index"
    )]
    pub index_git_dir: Option<PathBuf>,
    #[structopt(
        long,
        default_value = "https://github.com/rust-lang/crates.io-index.git",
        help = "Git URL used with --index-git-dir"
    )]
    pub index_git_url: String,
    #[structopt(
        long,
        default_value = "30",
        help = "Force a full reconciliation sync every N days when --state-file is set (0 disables periodic full sync)"
    )]
    pub full_sync_interval_days: u64,
    #[structopt(long)]
    pub debug: bool,
    #[structopt(skip)]
    partial_snapshot: Arc<AtomicBool>,
    #[structopt(skip)]
    pending_state: Arc<Mutex<Option<CratesSyncState>>>,
}

fn package_to_snapshot_meta(package: CratesIoPackage) -> SnapshotMeta {
    let key = format!(
        "{crate}/{crate}-{version}.crate",
        crate = package.name,
        version = package.vers
    );
    SnapshotMeta {
        key,
        checksum_method: Some(String::from("sha256")),
        checksum: Some(package.cksum),
        ..Default::default()
    }
}

fn parse_index_entry_bytes(buf: &[u8], out: &mut Vec<SnapshotMeta>) {
    let mut de = serde_json::Deserializer::from_slice(buf);
    while let Ok(package) = CratesIoPackage::deserialize(&mut de) {
        out.push(package_to_snapshot_meta(package));
    }
}

fn parse_crates_zip(
    zip_bytes: Vec<u8>,
    debug: bool,
    progress: &indicatif::ProgressBar,
) -> Result<Vec<SnapshotMeta>> {
    let mut data = std::io::Cursor::new(zip_bytes);
    let mut buf = Vec::new();
    let mut snapshot = Vec::new();

    loop {
        match zip::read::read_zipfile_from_stream(&mut data) {
            Ok(Some(mut file)) => {
                buf.clear();
                file.read_to_end(&mut buf)?;
                let before = snapshot.len();
                parse_index_entry_bytes(&buf, &mut snapshot);
                let added = snapshot.len() - before;
                if added > 0 {
                    progress.set_message(&snapshot[before].key);
                    progress.inc(added as u64);
                }
            }
            Ok(None) => break,
            Err(e) => return Err(e.into()),
        }
        if debug && snapshot.len() >= 10000 {
            break;
        }
    }

    Ok(snapshot)
}

fn load_state(path: &Path, logger: &Logger) -> Option<CratesSyncState> {
    let raw = match std::fs::read(path) {
        Ok(b) => b,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return None,
        Err(err) => {
            warn!(
                logger,
                "failed to read crates.io state file {:?}: {:?}", path, err
            );
            return None;
        }
    };
    let decoded = if raw.len() >= 2 && raw[0] == 0x1f && raw[1] == 0x8b {
        let mut dec = GzDecoder::new(&raw[..]);
        let mut out = Vec::new();
        if let Err(err) = dec.read_to_end(&mut out) {
            warn!(
                logger,
                "failed to gunzip crates.io state file {:?}: {:?}", path, err
            );
            return None;
        }
        out
    } else {
        raw
    };
    match serde_json::from_slice::<CratesSyncState>(&decoded) {
        Ok(state) if state.version == STATE_VERSION => Some(state),
        Ok(state) => {
            warn!(
                logger,
                "ignoring crates.io state file {:?} with unsupported version {}",
                path,
                state.version
            );
            None
        }
        Err(err) => {
            warn!(
                logger,
                "failed to parse crates.io state file {:?}: {:?}", path, err
            );
            None
        }
    }
}

fn save_state_atomic(path: &Path, state: &CratesSyncState) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let tmp_path = path.with_extension(format!("tmp.{}", std::process::id()));
    let json = serde_json::to_vec(state)?;
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(&json)?;
    let compressed = encoder.finish()?;
    std::fs::write(&tmp_path, compressed)?;
    std::fs::rename(&tmp_path, path)?;
    Ok(())
}

async fn run_git(git_dir: Option<&Path>, args: &[&str]) -> Result<Vec<u8>> {
    let mut cmd = Command::new("git");
    if let Some(dir) = git_dir {
        cmd.arg("--git-dir").arg(dir);
    }
    cmd.args(args);
    let output = cmd.output().await?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(Error::ProcessError(format!(
            "git {:?} failed ({}): {}",
            args,
            output.status,
            stderr.trim()
        )));
    }
    Ok(output.stdout)
}

async fn sync_index_git_repo(git_dir: &Path, git_url: &str, logger: &Logger) -> Result<String> {
    if !git_dir.join("HEAD").exists() {
        if let Some(parent) = git_dir.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        info!(logger, "initializing bare crates.io-index git cache"; "dir" => ?git_dir);
        run_git(None, &["init", "--bare", &git_dir.to_string_lossy()]).await?;
    }
    info!(logger, "fetching crates.io-index git updates"; "url" => git_url);
    run_git(
        Some(git_dir),
        &[
            "fetch",
            "--force",
            "--no-tags",
            git_url,
            "HEAD:refs/heads/master",
        ],
    )
    .await?;
    let head = run_git(Some(git_dir), &["rev-parse", "refs/heads/master"]).await?;
    Ok(String::from_utf8_lossy(&head).trim().to_string())
}

async fn git_is_ancestor(git_dir: &Path, ancestor: &str, descendant: &str) -> bool {
    Command::new("git")
        .arg("--git-dir")
        .arg(git_dir)
        .args(["merge-base", "--is-ancestor", ancestor, descendant])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .map(|s| s.success())
        .unwrap_or(false)
}

fn is_crate_index_path(path: &str) -> bool {
    !path.is_empty() && path != "config.json" && !path.starts_with('.')
}

async fn read_changed_crates_from_git(
    git_dir: &Path,
    prev_sha: &str,
    head_sha: &str,
) -> Result<Vec<SnapshotMeta>> {
    let diff_out = run_git(
        Some(git_dir),
        &[
            "diff",
            "--name-only",
            "--diff-filter=AM",
            &format!("{prev_sha}..{head_sha}"),
        ],
    )
    .await?;
    let paths: Vec<String> = String::from_utf8_lossy(&diff_out)
        .lines()
        .map(str::trim)
        .filter(|p| is_crate_index_path(p))
        .map(ToOwned::to_owned)
        .collect();
    if paths.is_empty() {
        return Ok(vec![]);
    }

    let mut child = Command::new("git")
        .arg("--git-dir")
        .arg(git_dir)
        .args(["cat-file", "--batch"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| Error::ProcessError("failed to open git cat-file stdin".to_string()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| Error::ProcessError("failed to open git cat-file stdout".to_string()))?;

    let head_owned = head_sha.to_string();
    let writer = tokio::spawn(async move {
        for path in paths {
            let line = format!("{head_owned}:{path}\n");
            stdin.write_all(line.as_bytes()).await?;
        }
        stdin.shutdown().await?;
        Ok::<_, std::io::Error>(())
    });

    let mut reader = BufReader::new(stdout);
    let mut header = String::new();
    let mut entries = Vec::new();
    let mut blob = Vec::new();

    loop {
        header.clear();
        let n = reader.read_line(&mut header).await?;
        if n == 0 {
            break;
        }
        let trimmed = header.trim_end();
        if trimmed.ends_with(" missing") {
            continue;
        }
        let parts: Vec<&str> = trimmed.split_whitespace().collect();
        if parts.len() < 3 {
            return Err(Error::ProcessError(format!(
                "unexpected git cat-file header: {trimmed}"
            )));
        }
        let size: usize = parts[2].parse().map_err(|err| {
            Error::ProcessError(format!("invalid git cat-file size in {trimmed:?}: {err}"))
        })?;
        blob.resize(size, 0);
        reader.read_exact(&mut blob).await?;
        // Consume trailing LF after object contents.
        let mut lf = [0u8; 1];
        reader.read_exact(&mut lf).await?;
        if parts[1] == "blob" {
            parse_index_entry_bytes(&blob, &mut entries);
        }
    }

    writer
        .await
        .map_err(|err| Error::ProcessError(format!("git cat-file writer panicked: {err}")))??;
    let status = child.wait().await?;
    if !status.success() {
        return Err(Error::ProcessError(format!(
            "git cat-file --batch exited with {status}"
        )));
    }
    Ok(entries)
}

async fn read_full_index_zip_from_git(git_dir: &Path, head_sha: &str) -> Result<Vec<u8>> {
    run_git(Some(git_dir), &["archive", "--format=zip", head_sha]).await
}

#[async_trait]
impl SnapshotStorage<SnapshotMeta> for CratesIo {
    async fn snapshot(
        &mut self,
        mission: Mission,
        _config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotMeta>> {
        let logger = mission.logger;
        let progress = mission.progress;
        let client = mission.client;

        let now_unix = Utc::now().timestamp();
        let prev_state = self
            .state_file
            .as_deref()
            .and_then(|p| load_state(p, &logger));

        let need_full_sync = match &prev_state {
            None => true,
            Some(prev) => {
                self.full_sync_interval_days > 0
                    && now_unix.saturating_sub(prev.last_full_sync_unix)
                        >= (self.full_sync_interval_days as i64).saturating_mul(86400)
            }
        };

        let head_sha = if let Some(ref git_dir) = self.index_git_dir {
            Some(sync_index_git_repo(git_dir, &self.index_git_url, &logger).await?)
        } else {
            None
        };

        // Fast git incremental path: diff only changed index files between commits.
        if !need_full_sync
            && let (Some(prev), Some(git_dir), Some(head)) = (
                &prev_state,
                self.index_git_dir.as_deref(),
                head_sha.as_deref(),
            )
            && let Some(prev_sha) = prev.last_index_commit.as_deref()
        {
            if prev_sha == head {
                info!(
                    logger,
                    "crates.io-index unchanged at {}; skipping incremental transfer", head
                );
                self.partial_snapshot.store(true, Ordering::SeqCst);
                *self.pending_state.lock().unwrap() = Some(CratesSyncState {
                    version: STATE_VERSION,
                    last_sync_unix: now_unix,
                    last_full_sync_unix: prev.last_full_sync_unix,
                    last_index_commit: Some(head.to_string()),
                    synced_keys: prev.synced_keys.clone(),
                });
                progress.finish_with_message("done");
                return Ok(vec![]);
            }
            if git_is_ancestor(git_dir, prev_sha, head).await {
                info!(
                    logger,
                    "incremental crates.io git diff {}..{}", prev_sha, head
                );
                let changed = read_changed_crates_from_git(git_dir, prev_sha, head).await?;
                let mut next_keys = prev.synced_keys.clone();
                let mut new_items = Vec::new();
                for item in changed {
                    if next_keys.insert(item.key.clone()) {
                        new_items.push(item);
                    }
                }
                info!(
                    logger,
                    "crates.io incremental git diff found {} new crate versions",
                    new_items.len()
                );
                self.partial_snapshot.store(true, Ordering::SeqCst);
                *self.pending_state.lock().unwrap() = Some(CratesSyncState {
                    version: STATE_VERSION,
                    last_sync_unix: now_unix,
                    last_full_sync_unix: prev.last_full_sync_unix,
                    last_index_commit: Some(head.to_string()),
                    synced_keys: next_keys,
                });
                progress.finish_with_message("done");
                return Ok(new_items);
            }
            warn!(
                logger,
                "crates.io-index history was rewritten ({} is not an ancestor of {}); falling back to state-file diff",
                prev_sha,
                head
            );
        }

        // Load full index archive (from local git cache or remote master.zip).
        let zip_bytes = if let (Some(git_dir), Some(head)) =
            (self.index_git_dir.as_deref(), head_sha.as_deref())
        {
            info!(
                logger,
                "exporting crates.io-index zip from local git cache..."
            );
            read_full_index_zip_from_git(git_dir, head).await?
        } else {
            info!(logger, "fetching crates.io-index zip...");
            progress.set_message("fetching crates.io-index zip...");
            client
                .get(&self.zip_master)
                .send()
                .await?
                .error_for_status()?
                .bytes()
                .await?
                .to_vec()
        };

        info!(logger, "parsing...");
        let debug = self.debug;
        let progress_clone = progress.clone();
        let all_items = tokio::task::spawn_blocking(move || {
            parse_crates_zip(zip_bytes, debug, &progress_clone)
        })
        .await
        .map_err(|err| {
            Error::ProcessError(format!("crates.io zip parse task panicked: {err}"))
        })??;

        progress.finish_with_message("done");

        if !need_full_sync && let Some(prev) = prev_state {
            // Incremental diff against saved state file (handles zip-only mode and git squashes).
            let mut next_keys = prev.synced_keys.clone();
            let mut new_items = Vec::new();
            for item in all_items {
                if next_keys.insert(item.key.clone()) {
                    new_items.push(item);
                }
            }
            info!(
                logger,
                "crates.io incremental state diff found {} new crate versions",
                new_items.len()
            );
            self.partial_snapshot.store(true, Ordering::SeqCst);
            *self.pending_state.lock().unwrap() = Some(CratesSyncState {
                version: STATE_VERSION,
                last_sync_unix: now_unix,
                last_full_sync_unix: prev.last_full_sync_unix,
                last_index_commit: head_sha,
                synced_keys: next_keys,
            });
            Ok(new_items)
        } else {
            self.partial_snapshot.store(false, Ordering::SeqCst);
            if self.state_file.is_some() {
                let synced_keys: HashSet<String> =
                    all_items.iter().map(|i| i.key.clone()).collect();
                *self.pending_state.lock().unwrap() = Some(CratesSyncState {
                    version: STATE_VERSION,
                    last_sync_unix: now_unix,
                    last_full_sync_unix: now_unix,
                    last_index_commit: head_sha,
                    synced_keys,
                });
            }
            Ok(all_items)
        }
    }

    fn is_partial_snapshot(&self) -> bool {
        self.partial_snapshot.load(Ordering::SeqCst)
    }

    async fn on_transfer_complete(&self, dry_run: bool) -> Result<()> {
        if dry_run {
            return Ok(());
        }
        if let Some(ref state_path) = self.state_file
            && let Some(state) = self.pending_state.lock().unwrap().clone()
        {
            save_state_atomic(state_path, &state)?;
        }
        Ok(())
    }

    fn info(&self) -> String {
        format!("crates.io, {:?}", self)
    }
}

#[async_trait]
impl SourceStorage<SnapshotMeta, TransferURL> for CratesIo {
    async fn get_object(&self, snapshot: &SnapshotMeta, _mission: &Mission) -> Result<TransferURL> {
        Ok(TransferURL(format!(
            "{}/{}",
            self.crates_base.trim_end_matches('/'),
            snapshot.key
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use indicatif::ProgressBar;
    use reqwest::Client;
    use slog::{Discard, o};

    fn test_mission() -> Mission {
        Mission {
            progress: ProgressBar::hidden(),
            client: Client::new(),
            logger: Logger::root(Discard, o!()),
        }
    }

    async fn git_commit_file(work_dir: &Path, rel_path: &str, contents: &str, msg: &str) {
        let full = work_dir.join(rel_path);
        std::fs::create_dir_all(full.parent().unwrap()).unwrap();
        std::fs::write(&full, contents).unwrap();
        run_git(None, &["-C", &work_dir.to_string_lossy(), "add", rel_path])
            .await
            .unwrap();
        run_git(
            None,
            &[
                "-C",
                &work_dir.to_string_lossy(),
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.com",
                "commit",
                "-m",
                msg,
            ],
        )
        .await
        .unwrap();
    }

    struct TestTempDir(PathBuf);

    impl TestTempDir {
        fn new(label: &str) -> Self {
            let unique = format!(
                "mirror-clone-{}-{}-{}",
                label,
                std::process::id(),
                Utc::now().timestamp_nanos_opt().unwrap_or_default()
            );
            let path = std::env::temp_dir().join(unique);
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TestTempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn incremental_git_sync_and_squash_fallback() {
        let dir = TestTempDir::new("crates-io");
        let upstream = dir.path().join("upstream");
        let git_cache = dir.path().join("index.git");
        let state_file = dir.path().join("state.json.gz");

        std::fs::create_dir_all(&upstream).unwrap();
        run_git(None, &["init", "-b", "master", &upstream.to_string_lossy()])
            .await
            .unwrap();
        git_commit_file(
            &upstream,
            "se/rd/serde",
            r#"{"name":"serde","vers":"1.0.0","cksum":"aaa"}"#,
            "add serde 1.0.0",
        )
        .await;

        let make_source = || CratesIo {
            zip_master: String::new(),
            crates_base: "https://static.crates.io/crates".to_string(),
            state_file: Some(state_file.clone()),
            index_git_dir: Some(git_cache.clone()),
            index_git_url: upstream.to_string_lossy().to_string(),
            full_sync_interval_days: 30,
            debug: false,
            partial_snapshot: Arc::new(AtomicBool::new(false)),
            pending_state: Arc::new(Mutex::new(None)),
        };

        // 1. First run has no state -> full snapshot.
        let mut src = make_source();
        let items = src
            .snapshot(
                test_mission(),
                &SnapshotConfig {
                    concurrent_resolve: 1,
                },
            )
            .await
            .unwrap();
        assert!(!src.is_partial_snapshot());
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].key, "serde/serde-1.0.0.crate");
        src.on_transfer_complete(false).await.unwrap();

        // 2. Second run with a new version + yank edit -> incremental git diff emits only new version.
        git_commit_file(
            &upstream,
            "se/rd/serde",
            "{\"name\":\"serde\",\"vers\":\"1.0.0\",\"cksum\":\"aaa\",\"yanked\":true}\n\
             {\"name\":\"serde\",\"vers\":\"1.0.1\",\"cksum\":\"bbb\"}\n",
            "add serde 1.0.1 and yank 1.0.0",
        )
        .await;
        let mut src = make_source();
        let items = src
            .snapshot(
                test_mission(),
                &SnapshotConfig {
                    concurrent_resolve: 1,
                },
            )
            .await
            .unwrap();
        assert!(src.is_partial_snapshot());
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].key, "serde/serde-1.0.1.crate");
        src.on_transfer_complete(false).await.unwrap();

        // 3. History squash (orphan root commit) -> falls back to state-file diff cleanly.
        run_git(
            None,
            &[
                "-C",
                &upstream.to_string_lossy(),
                "checkout",
                "--orphan",
                "squashed",
            ],
        )
        .await
        .unwrap();
        git_commit_file(
            &upstream,
            "to/ki/tokio",
            r#"{"name":"tokio","vers":"1.0.0","cksum":"ccc"}"#,
            "squashed root with tokio",
        )
        .await;
        run_git(
            None,
            &[
                "-C",
                &upstream.to_string_lossy(),
                "branch",
                "-M",
                "squashed",
                "master",
            ],
        )
        .await
        .unwrap();

        let mut src = make_source();
        let items = src
            .snapshot(
                test_mission(),
                &SnapshotConfig {
                    concurrent_resolve: 1,
                },
            )
            .await
            .unwrap();
        assert!(src.is_partial_snapshot());
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].key, "tokio/tokio-1.0.0.crate");
    }
}
