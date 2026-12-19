//! Replays every committed fuzz seed through its fuzz target's harness.
//!
//! The harnesses live in `fuzz/src/` and are the exact code the libFuzzer
//! targets run. Natively this is a quick regression run of the corpus; under
//! Miri (`scripts/miri.sh`) it drives those real, often malformed, inputs
//! through the parsers in the interpreter, which checks every step for
//! undefined behavior.

use std::path::Path;

#[path = "../fuzz/src/hash_slot.rs"]
mod hash_slot;
#[path = "../fuzz/src/parse_commands_limited.rs"]
mod parse_commands_limited;
#[path = "../fuzz/src/resp3_roundtrip.rs"]
mod resp3_roundtrip;
#[path = "../fuzz/src/resp_command.rs"]
mod resp_command;
#[path = "../fuzz/src/resp_parse.rs"]
mod resp_parse;
#[path = "../fuzz/src/resp_pipeline.rs"]
mod resp_pipeline;
#[path = "../fuzz/src/resp_roundtrip.rs"]
mod resp_roundtrip;
#[path = "../fuzz/src/serializer_injection.rs"]
mod serializer_injection;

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
fn hash_slot_seeds() {
    replay("hash_slot", hash_slot::run);
}

#[test]
fn parse_commands_limited_seeds() {
    replay("parse_commands_limited", parse_commands_limited::run);
}

#[test]
fn resp3_roundtrip_seeds() {
    replay("resp3_roundtrip", resp3_roundtrip::run);
}

#[test]
fn resp_command_seeds() {
    replay("resp_command", resp_command::run);
}

#[test]
fn resp_parse_seeds() {
    replay("resp_parse", resp_parse::run);
}

#[test]
fn resp_pipeline_seeds() {
    replay("resp_pipeline", resp_pipeline::run);
}

#[test]
fn resp_roundtrip_seeds() {
    replay("resp_roundtrip", resp_roundtrip::run);
}

#[test]
fn serializer_injection_seeds() {
    replay("serializer_injection", serializer_injection::run_bytes);
}

/// The `serializer_injection` seeds committed before `RespValue::Verbatim`
/// existed. The generator reads each variant selector as one byte and maps
/// every byte but `VERBATIM_SELECTOR` the way it always did, so each of these
/// decodes exactly as it was found unless it reaches that byte, which would
/// turn up as a `Verbatim`. Every one decoded before, so one that stops
/// decoding has also changed: the replay above would skip it without
/// serializing anything. Seeds added since are free to contain `Verbatim`.
const PRE_VERBATIM_SERIALIZER_SEEDS: [&str; 8] = [
    "3fa5bfd93317ad25772680071d5ac3259cd2384f",
    "720c0b16aa972a1d65ddcca0b488196ef4349343",
    "9f3a391305f3438b605461698271e98ce944b0f9",
    "9f7c72fa3bc928e0bee6a31f616b03e1113ebd48",
    "a0ed1ea09618cfd590a969d7620ad6793159c99c",
    "abfa48489c01b5090b225d474973e45e4ef6792c",
    "ac7027abad7900b43a00d4e1aa79582df09d96b0",
    "d8ac930480d78cd45fd53807c3a0e3cc0384377f",
];

#[test]
fn serializer_injection_pre_verbatim_seeds_decode_as_before() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz/seeds/serializer_injection");
    for name in PRE_VERBATIM_SERIALIZER_SEEDS {
        let data = std::fs::read(dir.join(name)).unwrap();
        let value = serializer_injection::decode(&data)
            .unwrap_or_else(|| panic!("seed {name} no longer decodes"));
        assert!(
            !serializer_injection::contains_verbatim(&value),
            "seed {name} now decodes differently: {value:?}"
        );
    }
}

/// `verbatim_crlf` drives the generator's `Verbatim` branch, with an embedded
/// CRLF in the data, through the replay under both protocols.
#[test]
fn serializer_injection_seeds_cover_verbatim() {
    let seed =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz/seeds/serializer_injection/verbatim_crlf");
    let value = serializer_injection::decode(&std::fs::read(seed).unwrap()).unwrap();
    assert!(serializer_injection::contains_verbatim(&value), "{value:?}");
}
