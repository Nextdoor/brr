//! Fuzz harnesses, one module per target in `fuzz_targets/`.
//!
//! Each module's `run` is the whole target body. The libFuzzer entry points
//! call it, and the parent crate's `tests/fuzz_seed_replay.rs` includes the
//! same files to replay the committed seed corpus, including under Miri.

pub mod manifest_parse;
