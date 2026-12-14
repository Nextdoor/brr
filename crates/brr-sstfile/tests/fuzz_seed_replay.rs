//! Replays every committed fuzz seed through its fuzz target's harness.
//!
//! The harnesses live in `fuzz/src/` and are the exact code the libFuzzer
//! targets run. Natively this is a quick regression run of the corpus; under
//! Miri (`scripts/miri.sh`) it drives those real, often malformed, inputs
//! through the SST parsers in the interpreter, which checks every step for
//! undefined behavior. Under Miri, zstd blocks take the decompression-error path
//! (see `compression.rs`); everything else runs as it does natively.

use std::path::Path;

#[path = "../fuzz/src/block_data.rs"]
mod block_data;
#[path = "../fuzz/src/block_index.rs"]
mod block_index;
#[path = "../fuzz/src/bloom.rs"]
mod bloom;
#[path = "../fuzz/src/decompress.rs"]
mod decompress;
#[path = "../fuzz/src/decompress_dict.rs"]
mod decompress_dict;
#[path = "../fuzz/src/sst_open.rs"]
mod sst_open;

/// Run `harness` over every file in `fuzz/seeds/<target>/`, in name order.
fn replay(target: &str, harness: fn(&[u8])) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fuzz/seeds")
        .join(target);
    let mut seeds: Vec<_> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_file())
        .collect();
    seeds.sort();
    assert!(!seeds.is_empty(), "no seeds in {}", dir.display());
    for seed in seeds {
        // Printed (and shown on failure) so a panicking seed is identifiable.
        println!("{}", seed.display());
        harness(&std::fs::read(&seed).unwrap());
    }
}

#[test]
fn block_data_seeds() {
    replay("block_data", block_data::run);
}

#[test]
fn block_index_seeds() {
    replay("block_index", block_index::run);
}

#[test]
fn bloom_seeds() {
    replay("bloom", bloom::run);
}

#[test]
fn decompress_seeds() {
    replay("decompress", decompress::run);
}

#[test]
fn decompress_dict_seeds() {
    replay("decompress_dict", decompress_dict::run);
}

#[test]
fn sst_open_seeds() {
    replay("sst_open", sst_open::run);
}
