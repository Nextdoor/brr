//! Replays every committed fuzz seed through its fuzz target's harness.
//!
//! The harnesses live in `fuzz/src/` and are the exact code the libFuzzer
//! targets run. Natively this is a quick regression run of the corpus; under
//! Miri (`scripts/miri.sh`) it drives those real, often malformed, inputs
//! through the manifest parser in the interpreter, which checks every step for
//! undefined behavior.

use std::path::Path;

#[path = "../fuzz/src/manifest_parse.rs"]
mod manifest_parse;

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
fn manifest_parse_seeds() {
    replay("manifest_parse", manifest_parse::run);
}
