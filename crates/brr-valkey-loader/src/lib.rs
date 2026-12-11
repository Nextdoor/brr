//! Load BRR test data into Valkey for benchmarking.
//!
//! This library provides functionality to read keyspace manifests and their
//! SST files, then load all key-value pairs into a Valkey instance.
//!
//! Performance features:
//! - Parallel loading across multiple Valkey connections
//! - Large pipeline batches (10k keys default)
//! - Single-pass SST iteration (no count pass)

use anyhow::{Context, Result};
use indicatif::{ProgressBar, ProgressStyle};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// Configuration for loading data into Valkey.
#[derive(Debug, Clone)]
pub struct LoadConfig {
    /// Batch size for Valkey pipeline operations.
    pub batch_size: usize,
    /// Whether to show progress bar.
    pub show_progress: bool,
    /// Number of parallel Valkey connections for loading.
    pub concurrency: usize,
}

impl Default for LoadConfig {
    fn default() -> Self {
        Self {
            batch_size: 10_000,
            show_progress: true,
            concurrency: 4,
        }
    }
}

/// Result of loading data into Valkey.
#[derive(Debug, Clone)]
pub struct LoadResult {
    /// Total number of keys loaded.
    pub keys_loaded: u64,
    /// Total bytes loaded (key + value sizes).
    pub bytes_loaded: u64,
}

/// Convert a file:// URL to a PathBuf.
pub fn url_to_path(url: &url::Url) -> Result<PathBuf> {
    if url.scheme() == "file" {
        Ok(PathBuf::from(url.path()))
    } else {
        anyhow::bail!(
            "Only file:// URLs are supported, got scheme '{}'",
            url.scheme()
        )
    }
}

/// Load a keyspace manifest into Valkey.
///
/// Reads all SST files referenced by the manifest and loads their key-value
/// pairs into the specified Valkey connection(s). Keys are prefixed with the
/// keyspace (e.g., `key:00000000` becomes `keyspace:key:00000000`).
///
/// Uses `config.concurrency` parallel Valkey connections to load SST files
/// concurrently.
pub fn load_manifest_to_valkey(
    manifest: &brr_storage::KeyspaceManifest,
    valkey_url: &str,
    db: i64,
    config: &LoadConfig,
) -> Result<LoadResult> {
    let sst_paths = manifest_sst_paths(manifest)?;

    if sst_paths.is_empty() {
        return Ok(LoadResult {
            keys_loaded: 0,
            bytes_loaded: 0,
        });
    }

    eprintln!(
        "Loading {} SST files with concurrency={}",
        sst_paths.len(),
        config.concurrency
    );
    let load_start = Instant::now();

    let total_keys = AtomicU64::new(0);
    let total_bytes = AtomicU64::new(0);

    // Set up shared progress bar
    let progress = if config.show_progress {
        let pb = ProgressBar::new_spinner();
        pb.set_style(
            ProgressStyle::default_spinner()
                .template("[{elapsed_precise}] {pos} keys ({per_sec})")
                .unwrap(),
        );
        pb.enable_steady_tick(std::time::Duration::from_millis(100));
        pb
    } else {
        ProgressBar::hidden()
    };

    // Determine effective concurrency
    let concurrency = config.concurrency.min(sst_paths.len()).max(1);

    // Distribute SST files across threads in round-robin fashion for balanced work
    let mut thread_work: Vec<Vec<PathBuf>> = (0..concurrency).map(|_| Vec::new()).collect();
    for (i, path) in sst_paths.into_iter().enumerate() {
        thread_work[i % concurrency].push(path);
    }

    let keyspace = &manifest.keyspace;

    std::thread::scope(|s| {
        let handles: Vec<_> = thread_work
            .into_iter()
            .map(|paths| {
                let pb = progress.clone();
                let total_keys = &total_keys;
                let total_bytes = &total_bytes;
                s.spawn(move || -> Result<()> {
                    // Each thread gets its own Valkey connection
                    let client = redis::Client::open(valkey_url)
                        .context("Failed to create Valkey client")?;
                    let mut conn = client
                        .get_connection()
                        .context("Failed to connect to Valkey")?;
                    redis::cmd("SELECT")
                        .arg(db)
                        .query::<()>(&mut conn)
                        .context("Failed to select Valkey database")?;

                    for sst_path in &paths {
                        let result =
                            load_sst_to_valkey(sst_path, keyspace, &mut conn, config, &pb)?;
                        total_keys.fetch_add(result.keys_loaded, Ordering::Relaxed);
                        total_bytes.fetch_add(result.bytes_loaded, Ordering::Relaxed);
                    }
                    Ok(())
                })
            })
            .collect();

        for handle in handles {
            handle.join().expect("Thread panicked")?;
        }

        Ok::<(), anyhow::Error>(())
    })?;

    progress.finish();

    let keys = total_keys.load(Ordering::Relaxed);
    let bytes = total_bytes.load(Ordering::Relaxed);
    let load_elapsed = load_start.elapsed();
    let throughput_mb = bytes as f64 / (1024.0 * 1024.0) / load_elapsed.as_secs_f64();
    eprintln!(
        "Valkey load: {} keys, {:.2} MB in {:.2}s ({:.0} MB/s, {:.0} keys/s)",
        keys,
        bytes as f64 / (1024.0 * 1024.0),
        load_elapsed.as_secs_f64(),
        throughput_mb,
        keys as f64 / load_elapsed.as_secs_f64()
    );

    Ok(LoadResult {
        keys_loaded: keys,
        bytes_loaded: bytes,
    })
}

fn manifest_sst_paths(manifest: &brr_storage::KeyspaceManifest) -> Result<Vec<PathBuf>> {
    manifest
        .all_files()
        .into_iter()
        .map(|file_info| url_to_path(file_info.url()))
        .collect()
}

/// Load an SST file into Valkey using pipelining.
///
/// Single-pass iteration: no separate count pass. Progress is reported
/// incrementally via the shared progress bar.
fn load_sst_to_valkey(
    sst_path: &Path,
    keyspace: &str,
    conn: &mut redis::Connection,
    config: &LoadConfig,
    progress: &ProgressBar,
) -> Result<LoadResult> {
    // Open a temporary RocksDB to read the SST file
    let temp_dir = tempfile::tempdir().context("Failed to create temp directory")?;
    let db_path = temp_dir.path().join("temp_db");

    let mut opts = rocksdb::Options::default();
    opts.create_if_missing(true);

    let db = rocksdb::DB::open(&opts, &db_path).context("Failed to open temporary RocksDB")?;

    let mut ingest_opts = rocksdb::IngestExternalFileOptions::default();
    ingest_opts.set_move_files(false);

    db.ingest_external_file_opts(&ingest_opts, vec![sst_path.to_str().unwrap()])
        .with_context(|| format!("Failed to ingest SST file: {}", sst_path.display()))?;

    // Single-pass: iterate and load into Valkey using pipelines (no count pass)
    let mut keys_loaded = 0u64;
    let mut bytes_loaded = 0u64;
    let mut pipe = redis::pipe();
    let mut batch_count = 0usize;

    let prefix = format!("{}:", keyspace);
    let mut key_buf = Vec::<u8>::new();

    for item in db.iterator(rocksdb::IteratorMode::Start) {
        let (key, value) = item.context("Failed to read from RocksDB")?;

        // Reuse key buffer: prefix + raw key, avoiding per-key String allocation.
        key_buf.clear();
        key_buf.extend_from_slice(prefix.as_bytes());
        key_buf.extend_from_slice(&key);

        bytes_loaded += key_buf.len() as u64 + value.len() as u64;

        pipe.set(&key_buf[..], value.as_ref()).ignore();
        batch_count += 1;

        if batch_count >= config.batch_size {
            pipe.query::<()>(conn)
                .context("Failed to execute Valkey pipeline")?;
            keys_loaded += batch_count as u64;
            progress.inc(batch_count as u64);
            pipe = redis::pipe();
            batch_count = 0;
        }
    }

    // Flush remaining batch
    if batch_count > 0 {
        pipe.query::<()>(conn)
            .context("Failed to execute final Valkey pipeline")?;
        keys_loaded += batch_count as u64;
        progress.inc(batch_count as u64);
    }

    Ok(LoadResult {
        keys_loaded,
        bytes_loaded,
    })
}

/// Load a single SST file into Valkey (public convenience wrapper).
///
/// Keys in the SST file are prefixed with the keyspace before storing in Valkey.
/// For example, a key `00000000` with keyspace `bench` becomes `bench:00000000`.
pub fn load_sst_to_valkey_single(
    sst_path: &Path,
    keyspace: &str,
    conn: &mut redis::Connection,
    config: &LoadConfig,
) -> Result<LoadResult> {
    load_sst_to_valkey(sst_path, keyspace, conn, config, &ProgressBar::hidden())
}

#[cfg(test)]
mod tests;
