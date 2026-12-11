//! In-place serving mode for benchmarks.
//!
//! Loads SST files directly from a manifest without S3 or manifest polling.
//! Point it at a directory produced by `brr-testgen` and it starts serving immediately.
//!
//! # Flow
//!
//! 1. Parse manifest file(s) from a directory
//! 2. Hard-link local SST files into the store (instant, no copying or hashing)
//! 3. Run the SST update pipeline (store check is a no-op, opens io_uring SST pools)

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use brr_storage::manifest::{FileInfo, KeyspaceManifest};
use brr_storage::Coordinator;
use tracing::info;

/// Parsed arguments for in-place serving mode.
pub struct InPlaceArgs {
    /// Path to manifest file or directory of manifest files.
    pub manifest: PathBuf,
    /// Server bind address.
    pub bind: SocketAddr,
}

/// Parse `serve-in-place` arguments from raw CLI args (after the subcommand).
///
/// Usage: `brr serve-in-place <manifest> [--bind ADDR]`
pub fn parse_args(args: &[String]) -> Result<InPlaceArgs> {
    let mut manifest: Option<PathBuf> = None;
    let mut bind: SocketAddr = "0.0.0.0:6379".parse().unwrap();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--bind" => {
                i += 1;
                bind = args
                    .get(i)
                    .context("--bind requires a value")?
                    .parse()
                    .context("invalid bind address")?;
            }
            arg if arg.starts_with('-') => {
                bail!("unknown option: {arg}");
            }
            _ => {
                manifest = Some(PathBuf::from(&args[i]));
            }
        }
        i += 1;
    }

    let manifest = manifest.context("Usage: brr serve-in-place <manifest-path> [--bind ADDR]")?;

    Ok(InPlaceArgs { manifest, bind })
}

/// Initialize the coordinator with in-place data from manifest files.
///
/// Hard-links local SST files into the store directory so that `store.update()`
/// finds them already present and skips the expensive copy+hash step.
/// Only SST metadata opening and state transitions run.
pub async fn init(coordinator: &Arc<Coordinator>, manifest_path: &Path) -> Result<()> {
    let manifests = load_manifests(manifest_path)?;

    if manifests.is_empty() {
        bail!("no manifest files found at {}", manifest_path.display());
    }

    let data_dir = &coordinator.config().data_dir;

    for manifest in &manifests {
        let keyspace = &manifest.keyspace;
        let files = manifest.versioned_files();

        if files.is_empty() {
            info!(keyspace, "Skipping keyspace with no files");
            continue;
        }

        // Pre-populate store with hard-links so ensure_files() is a no-op.
        let store_dir = data_dir.join("store").join(keyspace);
        std::fs::create_dir_all(&store_dir)
            .with_context(|| format!("failed to create store dir: {}", store_dir.display()))?;
        link_files_to_store(&files.all_files(), &store_dir)?;

        info!(
            keyspace,
            version = %files.version,
            total_files = files.all_files().len(),
            "Hard-linked SST files into store, opening SST metadata store"
        );

        // update() finds all files in store (no download), opens the shared SST
        // metadata store, and transitions state to Ready.
        let store = coordinator
            .create_store(keyspace.clone())
            .with_context(|| format!("failed to create keyspace store {keyspace}"))?;
        store
            .update(&files, brr_storage::keyspace_store::DownloadMode::Startup)
            .await
            .with_context(|| format!("failed to load keyspace {keyspace}"))?;

        info!(keyspace, "Keyspace ready for serving");
    }

    coordinator.mark_initial_reconcile_complete_for_loaded_stores();

    Ok(())
}

/// Hard-link local file:// SST files into the store directory.
///
/// Each file is linked as `{store_dir}/{checksum}.sst`. Files that already
/// exist in the store are skipped. Non-file:// URLs are an error
/// (serve-in-place only supports local files).
fn link_files_to_store(files: &[&FileInfo], store_dir: &Path) -> Result<()> {
    for file in files {
        let url = file.url();
        if url.scheme() != "file" {
            bail!("serve-in-place only supports file:// URLs, got: {}", url);
        }
        let source = PathBuf::from(url.path());
        let dest = store_dir.join(file.store_filename());
        if dest.exists() {
            continue;
        }
        std::fs::hard_link(&source, &dest).with_context(|| {
            format!(
                "failed to hard-link {} -> {} (same filesystem?)",
                source.display(),
                dest.display()
            )
        })?;
    }
    Ok(())
}

/// Load manifest files from a path (single file or directory of JSON files).
fn load_manifests(path: &Path) -> Result<Vec<KeyspaceManifest>> {
    if path.is_file() {
        return Ok(vec![load_manifest_file(path)?]);
    }

    if path.is_dir() {
        let mut manifests = Vec::new();
        for entry in std::fs::read_dir(path)? {
            let entry = entry?;
            let p = entry.path();
            if p.extension().is_some_and(|e| e == "json") {
                let manifest = load_manifest_file(&p)?;
                if !manifest.is_removal() {
                    manifests.push(manifest);
                }
            }
        }
        return Ok(manifests);
    }

    bail!("manifest path does not exist: {}", path.display());
}

fn load_manifest_file(path: &Path) -> Result<KeyspaceManifest> {
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read manifest: {}", path.display()))?;
    KeyspaceManifest::from_json(&content)
        .with_context(|| format!("failed to parse manifest: {}", path.display()))
}

#[cfg(test)]
mod tests;
