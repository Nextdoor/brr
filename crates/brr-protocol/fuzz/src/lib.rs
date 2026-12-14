//! Fuzz harnesses, one module per target in `fuzz_targets/`.
//!
//! Each module's `run` is the whole target body. The libFuzzer entry points
//! call it, and the parent crate's `tests/fuzz_seed_replay.rs` includes the
//! same files to replay the committed seed corpus, including under Miri.

pub mod hash_slot;
pub mod parse_commands_limited;
pub mod resp3_roundtrip;
pub mod resp_command;
pub mod resp_parse;
pub mod resp_pipeline;
pub mod resp_roundtrip;
pub mod serializer_injection;
