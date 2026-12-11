//! Load BRR test data into Valkey for benchmarking.
//!
//! This tool reads a keyspace manifest and its SST files, then loads
//! all key-value pairs into a Valkey instance for comparison benchmarking.

use anyhow::{Context, Result};
use brr_valkey_loader::{load_manifest_to_valkey, LoadConfig};
use clap::Parser;
use std::path::PathBuf;
use std::time::Instant;
use tracing::info;

/// Load BRR test data into Valkey.
#[derive(Parser, Debug)]
#[command(name = "brr-valkey-loader")]
#[command(about = "Load BRR keyspace data into Valkey for benchmarking")]
struct Args {
    /// Path to the keyspace manifest JSON file.
    #[arg(long, short = 'm')]
    manifest: PathBuf,

    /// Valkey URL (e.g., redis://127.0.0.1:6379).
    #[arg(long, short = 'r', default_value = "redis://127.0.0.1:6379")]
    valkey_url: String,

    /// Valkey database number to use.
    #[arg(long, short = 'd', default_value = "0")]
    db: i64,

    /// Batch size for Valkey pipeline operations.
    #[arg(long, short = 'b', default_value = "10000")]
    batch_size: usize,

    /// Number of parallel Valkey connections for loading.
    #[arg(long, short = 'c', default_value = "4")]
    concurrency: usize,

    /// Flush the Valkey database before loading.
    #[arg(long)]
    flush: bool,

    /// Measure and report memory usage after loading.
    #[arg(long)]
    measure_memory: bool,
}

fn main() -> Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt::init();

    let args = Args::parse();

    info!("Loading manifest from: {}", args.manifest.display());
    info!("Valkey URL: {}", args.valkey_url);

    // Read and parse manifest
    let manifest_content = std::fs::read_to_string(&args.manifest)
        .with_context(|| format!("Failed to read manifest: {}", args.manifest.display()))?;

    let manifest = brr_storage::KeyspaceManifest::from_json(&manifest_content)
        .context("Failed to parse manifest")?;

    info!("Keyspace: {}", manifest.keyspace);
    info!("Slot groups: {}", manifest.slot_groups.len());

    if manifest.slot_groups.len() > 1 {
        info!(
            "Manifest has {} slot groups — all will be loaded into Valkey.",
            manifest.slot_groups.len()
        );
    }

    // Optionally flush database before loading (needs a temporary connection)
    if args.flush {
        info!("Flushing Valkey database {}...", args.db);
        let client = redis::Client::open(args.valkey_url.as_str())
            .context("Failed to create Valkey client")?;
        let mut conn = client
            .get_connection()
            .context("Failed to connect to Valkey")?;
        redis::cmd("SELECT")
            .arg(args.db)
            .query::<()>(&mut conn)
            .context("Failed to select Valkey database")?;
        redis::cmd("FLUSHDB")
            .query::<()>(&mut conn)
            .context("Failed to flush Valkey database")?;
    }

    // Load data
    let config = LoadConfig {
        batch_size: args.batch_size,
        show_progress: true,
        concurrency: args.concurrency,
    };

    info!(
        "Loading with batch_size={}, concurrency={}",
        config.batch_size, config.concurrency
    );

    let start = Instant::now();
    let result = load_manifest_to_valkey(&manifest, &args.valkey_url, args.db, &config)?;
    let elapsed = start.elapsed();

    info!(
        "Loaded {} keys ({} bytes) in {:.2}s ({:.0} keys/sec)",
        result.keys_loaded,
        result.bytes_loaded,
        elapsed.as_secs_f64(),
        result.keys_loaded as f64 / elapsed.as_secs_f64()
    );

    // Measure memory if requested
    if args.measure_memory {
        let client = redis::Client::open(args.valkey_url.as_str())
            .context("Failed to create Valkey client")?;
        let mut conn = client
            .get_connection()
            .context("Failed to connect to Valkey")?;
        redis::cmd("SELECT")
            .arg(args.db)
            .query::<()>(&mut conn)
            .context("Failed to select Valkey database")?;

        let info: String = redis::cmd("INFO")
            .arg("memory")
            .query(&mut conn)
            .context("Failed to get Valkey memory info")?;

        println!("\n=== Valkey Memory Info ===");
        for line in info.lines() {
            if line.starts_with("used_memory:")
                || line.starts_with("used_memory_human:")
                || line.starts_with("used_memory_dataset:")
                || line.starts_with("used_memory_dataset_perc:")
            {
                println!("{}", line);
            }
        }
    }

    // Print summary
    println!("\n=== Load Summary ===");
    println!("Total keys:    {}", result.keys_loaded);
    println!(
        "Total bytes:   {} ({:.2} MB)",
        result.bytes_loaded,
        result.bytes_loaded as f64 / 1024.0 / 1024.0
    );
    println!("Load time:     {:.2}s", elapsed.as_secs_f64());
    println!(
        "Throughput:    {:.0} keys/sec",
        result.keys_loaded as f64 / elapsed.as_secs_f64()
    );

    Ok(())
}
