//! CLI for BRR test data generator.

use anyhow::Result;
use brr_testgen::{
    generate_test_data, CompressionConfig, TableLayout, TestDataConfig, ValueFormat,
};
use clap::{Parser, ValueEnum};
use rocksdb::DBCompressionType;
use std::path::PathBuf;

/// Compression algorithm choice for CLI.
#[derive(Debug, Clone, Copy, ValueEnum, Default)]
enum Compression {
    /// No compression
    #[default]
    None,
    /// Zstd compression
    Zstd,
    /// LZ4 compression (faster decompression than zstd, slightly worse ratio)
    Lz4,
}

/// Value format choice for CLI.
#[derive(Debug, Clone, Copy, ValueEnum, Default)]
enum ValueFormatCli {
    /// Random bytes with uniform size (32-96 bytes)
    #[default]
    RandomBytes,
    /// YCSB-style JSON with mixed sizes (~1KB average, incompressible)
    Ycsb,
    /// YCSB-style JSON with compressible patterns (~1KB average, ~60-80% ratio)
    YcsbCompressible,
}

/// SST table layout for generated files.
#[derive(Debug, Clone, Copy, ValueEnum, Default)]
enum TableLayoutCli {
    /// Partitioned index/filter blocks tuned for block-cache-backed serving.
    #[default]
    Partitioned,
    /// Full, unpartitioned index/filter blocks suited to no-block-cache benchmarks.
    Unpartitioned,
}

/// Test data generator for BRR.
#[derive(Parser, Debug)]
#[command(name = "brr-testgen")]
#[command(about = "Generate test SST files and manifests for BRR")]
struct Args {
    /// Output directory for generated files.
    #[arg(long, short = 'o')]
    output_dir: PathBuf,

    /// Keyspace name.
    #[arg(long, short = 'n')]
    keyspace: String,

    /// Number of keys to generate.
    #[arg(long, short = 'k', default_value = "1000")]
    num_keys: u64,

    /// Number of slot groups (each gets 16384/num_slot_groups slots).
    #[arg(long, short = 's', default_value = "64")]
    num_slot_groups: u32,

    /// Target SST size in MiB before splitting.
    /// Default is 1024 MiB (1 GiB) to keep file count low without creating
    /// overly large SSTs by default.
    #[arg(long, default_value = "1024")]
    target_sst_size_mb: u64,

    /// Version string for the manifest.
    #[arg(long, short = 'v', default_value = "v1")]
    version: String,

    /// Random seed for deterministic generation.
    #[arg(long, default_value = "42")]
    seed: u64,

    /// Dump expected keys and hex-encoded values to a JSON file.
    #[arg(long)]
    dump_keys: Option<PathBuf>,

    /// Compression algorithm (none, zstd, lz4).
    #[arg(long, short = 'c', default_value = "none")]
    compression: Compression,

    /// Compression level (zstd: 1-22, default 3; ignored for lz4).
    #[arg(long, default_value = "3")]
    compression_level: i32,

    /// Enable dictionary compression with specified dict size in bytes.
    /// Works with both zstd and lz4. Recommended: 16384 (16KB). Set to 0 to disable.
    #[arg(long, default_value = "0")]
    dict_bytes: i32,

    /// Training data size for dictionary (default: 100x dict size).
    /// Only used when --dict-bytes > 0.
    #[arg(long)]
    dict_train_bytes: Option<i32>,

    /// Value generation format.
    #[arg(long, short = 'f', default_value = "random-bytes")]
    value_format: ValueFormatCli,

    /// Target value size in bytes. Overrides the default size for the chosen format:
    /// random-bytes default is 32-96 bytes; ycsb default is mixed 100B-10KB.
    #[arg(long)]
    value_size: Option<u32>,

    /// SST table layout.
    #[arg(long, default_value = "partitioned")]
    table_layout: TableLayoutCli,

    /// Data block size in bytes. Defaults to a 4 KiB page-sized block.
    #[arg(long, default_value = "4096")]
    block_size: usize,

    /// Bloom filter bits per key. A value of 0 or below disables the filter.
    #[arg(long, default_value_t = 10)]
    bloom_bits_per_key: i32,

    /// Skip storing expected data in memory (for large datasets where verification isn't needed).
    /// Significantly reduces memory usage for datasets larger than available RAM.
    #[arg(long)]
    skip_expected_data: bool,

    /// Enable data block hash index (kDataBlockBinaryAndHash) for faster point
    /// lookups within each data block.
    #[arg(long)]
    data_block_hash_index: bool,

    /// Pad every data block to a block-size boundary (RocksDB block_align),
    /// so a random block read costs one device page instead of straddling
    /// two. Requires --compression none.
    #[arg(long)]
    block_align: bool,
}

fn format_size(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = KB * 1024;
    const GB: u64 = MB * 1024;

    if bytes >= GB {
        format!("{:.2} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.2} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.2} KB", bytes as f64 / KB as f64)
    } else {
        format!("{} bytes", bytes)
    }
}

fn main() -> Result<()> {
    let args = Args::parse();

    // Build compression config from CLI args
    let compression = match args.compression {
        Compression::None => CompressionConfig::default(),
        Compression::Zstd => {
            let train_bytes = args.dict_train_bytes.unwrap_or(args.dict_bytes * 100);
            CompressionConfig {
                compression_type: DBCompressionType::Zstd,
                level: args.compression_level,
                max_dict_bytes: args.dict_bytes,
                max_train_bytes: train_bytes,
            }
        }
        Compression::Lz4 => {
            let train_bytes = args.dict_train_bytes.unwrap_or(args.dict_bytes * 100);
            CompressionConfig {
                compression_type: DBCompressionType::Lz4,
                level: args.compression_level,
                max_dict_bytes: args.dict_bytes,
                max_train_bytes: train_bytes,
            }
        }
    };

    println!("Generating test data for keyspace: {}", args.keyspace);
    println!("  Output directory: {}", args.output_dir.display());
    println!(
        "  Keys: {}, Slot groups: {}",
        args.num_keys, args.num_slot_groups
    );
    println!("  Version: {}, Seed: {}", args.version, args.seed);
    match args.compression {
        Compression::None => println!("  Compression: none"),
        Compression::Zstd => {
            if args.dict_bytes > 0 {
                println!(
                    "  Compression: zstd (level={}, dict={}KB)",
                    args.compression_level,
                    args.dict_bytes / 1024
                );
            } else {
                println!("  Compression: zstd (level={})", args.compression_level);
            }
        }
        Compression::Lz4 => {
            if args.dict_bytes > 0 {
                println!("  Compression: lz4 (dict={}KB)", args.dict_bytes / 1024);
            } else {
                println!("  Compression: lz4");
            }
        }
    }

    // Convert CLI value format to library type
    let value_format = match args.value_format {
        ValueFormatCli::RandomBytes => ValueFormat::RandomBytes,
        ValueFormatCli::Ycsb => ValueFormat::Ycsb,
        ValueFormatCli::YcsbCompressible => ValueFormat::YcsbCompressible,
    };

    match (args.value_format, args.value_size) {
        (ValueFormatCli::RandomBytes, Some(size)) => {
            println!("  Value format: random-bytes ({} bytes)", size);
        }
        (ValueFormatCli::RandomBytes, None) => {
            println!("  Value format: random-bytes (32-96 bytes)");
        }
        (ValueFormatCli::Ycsb, Some(size)) => {
            println!("  Value format: ycsb (target {} bytes)", size);
        }
        (ValueFormatCli::Ycsb, None) => {
            println!("  Value format: ycsb (mixed sizes, ~1KB avg)");
        }
        (ValueFormatCli::YcsbCompressible, Some(size)) => {
            println!("  Value format: ycsb-compressible (target {} bytes)", size);
        }
        (ValueFormatCli::YcsbCompressible, None) => {
            println!("  Value format: ycsb-compressible (mixed sizes, ~1KB avg)");
        }
    }
    match args.table_layout {
        TableLayoutCli::Partitioned => println!("  Table layout: partitioned index/filter"),
        TableLayoutCli::Unpartitioned => println!("  Table layout: unpartitioned index/filter"),
    }
    println!("  Data block size: {} bytes", args.block_size);
    if args.bloom_bits_per_key > 0 {
        println!("  Bloom filter: {} bits/key", args.bloom_bits_per_key);
    } else {
        println!("  Bloom filter: disabled");
    }
    if args.data_block_hash_index {
        println!("  Data block hash index: enabled");
    }
    if args.block_align {
        println!("  Block alignment: enabled (blocks padded to block-size boundaries)");
    }
    if args.skip_expected_data {
        println!("  Expected data: SKIPPED (reduced memory usage)");
    }

    let config = TestDataConfig {
        keyspace: args.keyspace,
        num_keys: args.num_keys,
        num_slot_groups: args.num_slot_groups,
        version: args.version,
        seed: args.seed,
        compression,
        target_sst_size: args.target_sst_size_mb * 1024 * 1024,
        value_format,
        value_size: args.value_size,
        table_layout: match args.table_layout {
            TableLayoutCli::Partitioned => TableLayout::Partitioned,
            TableLayoutCli::Unpartitioned => TableLayout::Unpartitioned,
        },
        block_size: args.block_size,
        bloom_bits_per_key: args.bloom_bits_per_key,
        use_data_block_hash_index: args.data_block_hash_index,
        block_align: args.block_align,
        skip_expected_data: args.skip_expected_data,
    };

    let start_time = std::time::Instant::now();
    let result = generate_test_data(&args.output_dir, &config)?;
    let elapsed = start_time.elapsed();

    if let Some(dump_path) = &args.dump_keys {
        if args.skip_expected_data {
            eprintln!("Warning: --dump-keys has no effect with --skip-expected-data");
        } else {
            let keys: Vec<serde_json::Value> = result
                .expected_data
                .iter()
                .map(
                    |(key, value)| serde_json::json!({"key": key, "value_hex": hex::encode(value)}),
                )
                .collect();
            let dump = serde_json::json!({"keyspace": config.keyspace, "keys": keys});
            std::fs::write(dump_path, serde_json::to_string_pretty(&dump)?)?;
            println!("  Keys dumped to: {}", dump_path.display());
        }
    }

    // Print summary
    let total_files: usize = result
        .manifest
        .slot_groups
        .iter()
        .map(|s| s.base.len())
        .sum();
    let total_size: u64 = result
        .manifest
        .slot_groups
        .iter()
        .flat_map(|s| s.base.iter())
        .map(|f| f.size_bytes)
        .sum();

    let throughput_mb = total_size as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64();
    println!("\nSummary:");
    println!("  Total files: {}", total_files);
    println!("  Total size: {}", format_size(total_size));
    if args.skip_expected_data {
        println!(
            "  Keys generated: {} (total, expected data not tracked)",
            config.num_keys
        );
    } else {
        println!("  Keys generated: {}", result.expected_data.len());
    }
    println!("  Manifest: {}", result.manifest_path.display());
    println!(
        "  Elapsed: {:.2}s ({:.0} MB/s)",
        elapsed.as_secs_f64(),
        throughput_mb
    );

    Ok(())
}
