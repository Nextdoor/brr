#![no_main]

// The harness lives in ../src/decompress_dict.rs so the crate's seed-replay test
// (tests/fuzz_seed_replay.rs) can run the same code, including under Miri.
libfuzzer_sys::fuzz_target!(|data: &[u8]| brr_sstfile_fuzz::decompress_dict::run(data));
