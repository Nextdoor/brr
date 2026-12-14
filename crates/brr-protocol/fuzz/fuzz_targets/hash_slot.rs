#![no_main]

// The harness lives in ../src/hash_slot.rs so the crate's seed-replay test
// (tests/fuzz_seed_replay.rs) can run the same code, including under Miri.
libfuzzer_sys::fuzz_target!(|data: &[u8]| brr_protocol_fuzz::hash_slot::run(data));
