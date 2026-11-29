#![deny(clippy::all)]
#![allow(clippy::enum_variant_names)]

use std::path::Path;

use lazy_static::lazy_static;
use structopt::StructOpt;

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

use common::SnapshotConfig;
use error::Result;
use file_backend::FileBackend;
use opts::{Source, Target};
use s3::S3Backend;
use simple_diff_transfer::SimpleDiffTransfer;

use crate::github_release::GitHubRelease;
use crate::homebrew::Homebrew;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: Jemalloc = Jemalloc;

mod checksum_pipe;
mod common;
mod conda;
mod crates_io;
mod dart;
mod error;
mod file_backend;
mod filter_pipe;
mod flathub;
mod ghcup;
mod github_release;
mod gradle;
mod homebrew;
mod index_pipe;
#[macro_use]
mod merge_pipe;
mod lean;
mod metadata;
mod opts;
mod pypi;
mod python_version;
mod rewrite_pipe;
mod rsync;
mod rustup;
mod s3;
mod simple_diff_transfer;
mod simple_repository_source;
mod stream_pipe;
mod timeout;
mod traits;
mod utils;

macro_rules! index_bytes_pipe {
    ($buffer_path: expr, $prefix: expr, $use_snapshot_last_modified: expr, $max_depth: expr) => {
        |source| {
            let source = stream_pipe::ByteStreamPipe::new(
                source,
                $buffer_path.clone().unwrap(),
                $use_snapshot_last_modified,
            );
            index_pipe::IndexPipe::new(
                source,
                $buffer_path.clone().unwrap(),
                $prefix.clone().unwrap(),
                $max_depth,
            )
        }
    };
}

macro_rules! index_checksum_bytes_pipe {
    ($buffer_path: expr, $prefix: expr, $use_snapshot_last_modified: expr, $max_depth: expr) => {
        |source| {
            let bytestream = stream_pipe::ByteStreamPipe::new(
                source,
                $buffer_path.clone().unwrap(),
                $use_snapshot_last_modified,
            );
            let checksum = checksum_pipe::ChecksumPipe::new(bytestream);
            index_pipe::IndexPipe::new(
                checksum,
                $buffer_path.clone().unwrap(),
                $prefix.clone().unwrap(),
                $max_depth,
            )
        }
    };
}

macro_rules! id_pipe {
    () => {
        |src| src
    };
}

macro_rules! transfer {
    ($opts: expr, $source: expr, $transfer_config: expr, $pipes: expr) => {
        match $opts.target_type {
            Target::S3 => {
                let target = S3Backend::new($opts.s3_config.clone().into()).await;
                let pipes = $pipes;
                let source = pipes($source);
                let transfer = SimpleDiffTransfer::new(source, target, $transfer_config);
                transfer.transfer().await?
            }
            Target::File => {
                let target: FileBackend = $opts.file_config.clone().into();
                let pipes = $pipes;
                let source = pipes($source);
                let transfer = SimpleDiffTransfer::new(source, target, $transfer_config);
                transfer.transfer().await?
            }
        }
    };
}

lazy_static! {
    static ref HASKELL_PATTERN: regex::Regex =
        regex::Regex::new("https://downloads.haskell.org").unwrap();
}
const HLS_URL: &str = "https://github.com/haskell/haskell-language-server";
const STACK_URL: &str = "https://github.com/commercialhaskell/stack";
const HASKELL_URL: &str = "https://downloads.haskell.org";

/// Install the process-level rustls CryptoProvider.
///
/// Both the `ring` and `aws-lc-rs` rustls features end up enabled in this crate
/// (google-bigquery2/yup-oauth2 enable `ring`; reqwest and aws-sdk-s3 enable
/// `aws-lc-rs`), so `CryptoProvider::from_crate_features()` cannot pick a provider
/// and rustls panics with "Could not automatically determine the process-level
/// CryptoProvider" on the first `ClientConfig::builder()` call. `aws-lc-rs` matches
/// what the AWS SDK uses internally, so both stacks share the same provider.
/// Installing explicitly is idempotent: a second call (e.g. from a test harness)
/// fails and is ignored.
fn install_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

fn main() {
    install_crypto_provider();

    let mut opts: opts::Opts = opts::Opts::from_args();
    if matches!(&opts.source, Source::Conda(_)) && opts.s3_config.s3_prefix_hint_mode.is_none() {
        opts.s3_config.s3_prefix_hint_mode = Some("conda".to_string());
    }
    if matches!(&opts.source, Source::CratesIo(_)) && opts.s3_config.s3_prefix_hint_mode.is_none() {
        opts.s3_config.s3_prefix_hint_mode = Some("crates".to_string());
    }
    // Keep generated package indexes in a deletable namespace separate from
    // on-demand artifact objects stored directly below the configured prefix.
    if matches!(&opts.source, Source::SimpleRepository(_))
        && matches!(&opts.target_type, Target::S3)
        && let Some(prefix) = opts.s3_config.s3_prefix.as_mut()
    {
        *prefix = simple_repository_source::s3_index_prefix(prefix);
    }

    // create runtime
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    if let Some(worker) = opts.workers {
        runtime.worker_threads(worker);
    }
    runtime.enable_all();

    let runtime = runtime.build().unwrap();

    // parse config
    let snapshot_config = SnapshotConfig {
        concurrent_resolve: opts.concurrent_resolve,
    };
    let transfer_config = simple_diff_transfer::SimpleDiffTransferConfig {
        progress: opts.progress,
        concurrent_transfer: opts.transfer_config.concurrent_transfer,
        no_delete: opts.transfer_config.no_delete,
        print_plan: opts.transfer_config.print_plan,
        dry_run: opts.transfer_config.dry_run,
        force_all: opts.transfer_config.force_all,
        snapshot_config,
    };

    if let Err(err) = runtime.block_on(async {
        let buffer_path = opts
            .s3_config
            .s3_buffer_path
            .clone()
            .or_else(|| opts.file_config.file_buffer_path.clone());
        let prefix = opts
            .s3_config
            .s3_prefix
            .clone()
            .or_else(|| Some(String::from("Root")));
        match opts.source {
            Source::Pypi(source) => {
                let pipe = |source| {
                    stream_pipe::ByteStreamPipe::new(source, buffer_path.clone().unwrap(), false)
                };
                transfer!(opts, source, transfer_config, pipe);
            }
            Source::Homebrew(config) => {
                let source = Homebrew::new(config);
                transfer!(
                    opts,
                    source,
                    transfer_config,
                    index_checksum_bytes_pipe!(buffer_path, prefix, false, 999)
                );
            }
            Source::CratesIo(source) => {
                let checksum_pipe = |source| {
                    let bytestream = stream_pipe::ByteStreamPipe::new(
                        source,
                        buffer_path.clone().unwrap(),
                        false,
                    );
                    checksum_pipe::ChecksumPipe::new(bytestream)
                };
                transfer!(opts, source, transfer_config, checksum_pipe);
            }
            Source::Conda(config) => {
                let source = conda::Conda::new(config);
                transfer!(
                    opts,
                    source,
                    transfer_config,
                    index_checksum_bytes_pipe!(buffer_path, prefix, false, 999)
                );
            }
            Source::Rsync(source) => {
                transfer!(
                    opts,
                    source,
                    transfer_config,
                    index_bytes_pipe!(buffer_path, prefix, false, 999)
                );
            }
            Source::GithubRelease(source) => {
                transfer!(
                    opts,
                    source,
                    transfer_config,
                    index_bytes_pipe!(buffer_path, prefix, true, 999)
                );
            }
            Source::DartPub(source) => {
                let checksum_pipe = |source| {
                    let bytestream = stream_pipe::ByteStreamPipe::new(
                        source,
                        buffer_path.clone().unwrap(),
                        false,
                    );
                    checksum_pipe::ChecksumPipe::new(bytestream)
                };
                if matches!(opts.target_type, Target::File) || source.state_file.is_some() {
                    transfer!(opts, source, transfer_config, checksum_pipe);
                } else {
                    transfer!(
                        opts,
                        source,
                        transfer_config,
                        index_checksum_bytes_pipe!(buffer_path, prefix, false, 999)
                    );
                }
            }
            Source::Gradle(source) => {
                transfer!(
                    opts,
                    source,
                    transfer_config,
                    index_bytes_pipe!(buffer_path, prefix, false, 999)
                );
            }
            Source::Ghcup(source) => {
                let target_mirror = source.target_mirror.clone();

                let script_src = rewrite_pipe::RewritePipe::new(
                    stream_pipe::ByteStreamPipe::new(
                        source.get_script(),
                        buffer_path.clone().expect("buffer path is not present"),
                        false,
                    ),
                    buffer_path.clone().unwrap(),
                    utils::fn_regex_rewrite(
                        &HASKELL_PATTERN,
                        Path::new(&target_mirror)
                            .join("packages")
                            .to_str()
                            .unwrap()
                            .to_string(),
                    ),
                    999999,
                );

                let yaml_rewrite_fn = move |src: String| -> Result<String> {
                    Ok(src
                        .replace(
                            HASKELL_URL,
                            Path::new(&target_mirror).join("packages").to_str().unwrap(),
                        )
                        .replace(
                            STACK_URL,
                            Path::new(&target_mirror).join("stack").to_str().unwrap(),
                        )
                        .replace(
                            HLS_URL,
                            Path::new(&target_mirror).join("hls").to_str().unwrap(),
                        ))
                };
                let yaml_legacy_src = rewrite_pipe::RewritePipe::new(
                    stream_pipe::ByteStreamPipe::new(
                        source.get_yaml(true),
                        buffer_path.clone().unwrap(),
                        true,
                    ),
                    buffer_path.clone().unwrap(),
                    yaml_rewrite_fn,
                    999999,
                );

                let yaml_src = stream_pipe::ByteStreamPipe::new(
                    source.get_yaml(false),
                    buffer_path.clone().unwrap(),
                    true,
                );

                let packages_src = stream_pipe::ByteStreamPipe::new(
                    source.get_packages(),
                    buffer_path.clone().unwrap(),
                    false,
                );
                let stack_src = stream_pipe::ByteStreamPipe::new(
                    GitHubRelease::new(
                        String::from("commercialhaskell/stack"),
                        source.retain_stack_versions,
                    ),
                    buffer_path.clone().unwrap(),
                    true,
                );
                let hls_src = stream_pipe::ByteStreamPipe::new(
                    GitHubRelease::new(
                        String::from("haskell/haskell-language-server"),
                        source.retain_hls_versions,
                    ),
                    buffer_path.clone().unwrap(),
                    true,
                );

                let unified = merge_pipe! {
                    packages: packages_src,
                    hls: hls_src,
                    stack: stack_src,
                    yaml: yaml_legacy_src,
                    yaml_v2: yaml_src,
                    script: script_src,
                };

                let indexed = index_pipe::IndexPipe::new(
                    unified,
                    buffer_path.clone().unwrap(),
                    prefix.clone().unwrap(),
                    999,
                );

                transfer!(opts, indexed, transfer_config, id_pipe!());
            }
            Source::Rustup(source) => {
                transfer!(
                    opts,
                    source,
                    transfer_config,
                    index_bytes_pipe!(buffer_path, prefix, false, 999)
                );
            }
            Source::Elan(source) => {
                let elan_src = stream_pipe::ByteStreamPipe::new(
                    GitHubRelease::new(
                        String::from("leanprover/elan"),
                        source.retain_elan_versions,
                    ),
                    buffer_path.clone().unwrap(),
                    true,
                );
                let glean_src = stream_pipe::ByteStreamPipe::new(
                    GitHubRelease::new(
                        String::from("alissa-tung/glean"),
                        source.retain_glean_versions,
                    ),
                    buffer_path.clone().unwrap(),
                    true,
                );
                let lean_src = stream_pipe::ByteStreamPipe::new(
                    GitHubRelease::new(
                        String::from("leanprover/lean4"),
                        source.retain_lean_versions,
                    ),
                    buffer_path.clone().unwrap(),
                    true,
                );
                let lean_nightly_src = stream_pipe::ByteStreamPipe::new(
                    GitHubRelease::new(
                        String::from("leanprover/lean4-nightly"),
                        source.retain_lean_nightly_versions,
                    ),
                    buffer_path.clone().unwrap(),
                    true,
                );
                let proofwidgets_src = stream_pipe::ByteStreamPipe::new(
                    GitHubRelease::new(
                        String::from("leanprover-community/ProofWidgets4"),
                        source.retain_proofwidgets_versions,
                    ),
                    buffer_path.clone().unwrap(),
                    true,
                );
                let lean_org_repo_src = merge_pipe! {
                    lean4: lean_src,
                    lean4_nightly: lean_nightly_src,
                };
                let unified = merge_pipe! {
                    elan: elan_src,
                    leanprover: lean_org_repo_src,
                    glean: glean_src,
                    proofwidgets: proofwidgets_src,
                };
                let indexed = index_pipe::IndexPipe::new(
                    unified,
                    buffer_path.clone().unwrap(),
                    prefix.clone().unwrap(),
                    999,
                );

                transfer!(opts, indexed, transfer_config, id_pipe!());
            }
            Source::SimpleRepository(source) => {
                transfer!(opts, source, transfer_config, id_pipe!());
            }
            Source::Flathub(source) => {
                let pipe = |source| {
                    stream_pipe::ByteStreamPipe::new(source, buffer_path.clone().unwrap(), false)
                };
                transfer!(opts, source, transfer_config, pipe);
            }
        }
        Ok::<(), error::Error>(())
    }) {
        eprintln!("Fatal: transfer failed: {}", err);
        std::process::exit(1);
    }
}
