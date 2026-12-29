//! Generates a seed corpus for the `brr-protocol` fuzz targets.
//!
//! The RESP parsers are reachable from random bytes, but a fuzzer wastes most
//! of a short run rediscovering frame structure (length-prefixed bulk strings,
//! CRLF framing, nested arrays). Seeding with real, well-formed frames lets
//! libFuzzer start from valid inputs and mutate toward the interesting edges.
//!
//! Run from anywhere in the workspace:
//!
//! ```sh
//! cargo run -p brr-protocol --example gen_fuzz_seeds
//! ```
//!
//! Re-run after extending the protocol surface, and commit the output.

use std::fs;
use std::path::{Path, PathBuf};

/// Build a RESP array of bulk strings (the wire form of a client command).
fn cmd(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(format!("${}\r\n", a.len()).into_bytes().as_slice());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn main() {
    let seeds_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("fuzz/seeds");

    // Client commands: arrays of bulk strings. These drive `resp_command`,
    // `resp_pipeline`, and the array branch of `resp_parse`.
    let commands: &[(&str, Vec<u8>)] = &[
        ("ping", cmd(&[b"PING"])),
        ("ping_msg", cmd(&[b"PING", b"hello"])),
        ("get", cmd(&[b"GET", b"mykey"])),
        ("set", cmd(&[b"SET", b"mykey", b"myvalue"])),
        ("set_binary", cmd(&[b"SET", b"k", b"\x00\x01\x02\r\n\xff"])),
        ("mget", cmd(&[b"MGET", b"k1", b"k2", b"k3"])),
        (
            "exists_wide",
            cmd(&[
                b"EXISTS", b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h", b"i",
            ]),
        ),
        ("del", cmd(&[b"DEL", b"k"])),
        ("hello3", cmd(&[b"HELLO", b"3"])),
        (
            "scan",
            cmd(&[b"SCAN", b"0", b"MATCH", b"*", b"COUNT", b"100"]),
        ),
        ("empty_bulk", cmd(&[b"SET", b"k", b""])),
        ("empty_array", b"*0\r\n".to_vec()),
    ];

    // Standalone RESP values (both RESP2 and RESP3 typed replies). These drive
    // `resp_parse`; the RESP2-representable subset also seeds `resp_roundtrip`.
    let resp2_values: &[(&str, &[u8])] = &[
        ("simple_ok", b"+OK\r\n"),
        ("simple_pong", b"+PONG\r\n"),
        ("error", b"-ERR unknown command\r\n"),
        ("integer", b":12345\r\n"),
        ("integer_neg", b":-1\r\n"),
        ("bulk", b"$5\r\nhello\r\n"),
        ("bulk_empty", b"$0\r\n\r\n"),
        ("bulk_null", b"$-1\r\n"),
        ("array_null", b"*-1\r\n"),
        ("array_mixed", b"*3\r\n:1\r\n$3\r\nfoo\r\n+bar\r\n"),
        ("array_nested", b"*2\r\n*2\r\n:1\r\n:2\r\n$3\r\nbaz\r\n"),
    ];

    let resp3_values: &[(&str, &[u8])] = &[
        ("null", b"_\r\n"),
        ("boolean_true", b"#t\r\n"),
        ("boolean_false", b"#f\r\n"),
        ("double", b",3.141592\r\n"),
        ("double_inf", b",inf\r\n"),
        (
            "big_number",
            b"(3492890328409238509324850943850943825024385\r\n",
        ),
        ("verbatim", b"=15\r\ntxt:Some string\r\n"),
        ("map", b"%2\r\n+key1\r\n:1\r\n+key2\r\n:2\r\n"),
        ("set", b"~3\r\n+a\r\n+b\r\n+c\r\n"),
        ("push", b">2\r\n+pubsub\r\n+msg\r\n"),
    ];

    let mut total = 0;
    for (name, bytes) in commands {
        total += write_to(&seeds_root, "resp_command", name, bytes);
        total += write_to(&seeds_root, "resp_pipeline", name, bytes);
        total += write_to(&seeds_root, "resp_parse", name, bytes);
    }
    for (name, bytes) in resp2_values {
        total += write_to(&seeds_root, "resp_parse", name, bytes);
        total += write_to(&seeds_root, "resp_roundtrip", name, bytes);
    }
    for (name, bytes) in resp3_values {
        total += write_to(&seeds_root, "resp_parse", name, bytes);
    }

    // Pipelines: several commands back-to-back in one buffer, which is what
    // `resp_pipeline` (and the real connection read loop) actually sees.
    let pipelines: &[(&str, Vec<u8>)] = &[
        (
            "pipe_ping_x3",
            [cmd(&[b"PING"]), cmd(&[b"PING"]), cmd(&[b"PING"])].concat(),
        ),
        (
            "pipe_get_set",
            [cmd(&[b"SET", b"k", b"v"]), cmd(&[b"GET", b"k"])].concat(),
        ),
        (
            "pipe_mixed",
            [
                cmd(&[b"PING"]),
                cmd(&[b"MGET", b"a", b"b"]),
                cmd(&[b"DEL", b"a"]),
            ]
            .concat(),
        ),
        // A complete command followed by a partial one (exercises the
        // "consume what's complete, keep the remainder" path).
        (
            "pipe_partial_tail",
            [cmd(&[b"PING"]), b"*2\r\n$3\r\nGET\r\n".to_vec()].concat(),
        ),
    ];
    for (name, bytes) in pipelines {
        total += write_to(&seeds_root, "resp_pipeline", name, bytes);
    }

    // A command cut before its final CRLF. Only `resp_command` gets it: the
    // `commands` above are whole frames, and seed the other targets too.
    total += write_to(
        &seeds_root,
        "resp_command",
        "truncated_ping",
        b"*1\r\n$4\r\nPING",
    );

    println!("wrote {total} seed files under {}", seeds_root.display());
}

fn write_to(seeds_root: &Path, target: &str, name: &str, bytes: &[u8]) -> usize {
    let dir = seeds_root.join(target);
    fs::create_dir_all(&dir).expect("create seed dir");
    fs::write(dir.join(name), bytes).expect("write seed");
    1
}
