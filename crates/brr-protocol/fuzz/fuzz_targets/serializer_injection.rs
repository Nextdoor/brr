#![no_main]

// The harness lives in ../src/serializer_injection.rs so the crate's seed-replay test
// (tests/fuzz_seed_replay.rs) can run the same code, including under Miri.
libfuzzer_sys::fuzz_target!(
    |input: brr_protocol_fuzz::serializer_injection::ArbRespValue| {
        brr_protocol_fuzz::serializer_injection::run(input)
    }
);
