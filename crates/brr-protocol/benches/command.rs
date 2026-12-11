use brr_protocol::{Command, RespValue};
use criterion::{black_box, criterion_group, criterion_main, Criterion};

/// Helper to create command arrays
fn make_cmd(args: &[&[u8]]) -> RespValue {
    RespValue::Array(Some(
        args.iter()
            .map(|a| RespValue::BulkString(Some(a.to_vec().into())))
            .collect(),
    ))
}

/// Benchmark parsing data commands
fn bench_parse_data_commands(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_data_commands");

    let cmd = make_cmd(&[b"GET", b"mykey"]);
    group.bench_function("get", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"GET", b"user:1000:profile:settings:preferences"]);
    group.bench_function("get_long_key", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"MGET", b"key1", b"key2"]);
    group.bench_function("mget_2_keys", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"MGET", b"key1", b"key2", b"key3", b"key4", b"key5"]);
    group.bench_function("mget_5_keys", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let keys: Vec<&[u8]> = (0..10).map(|_| &b"key"[..]).collect();
    let mut args = vec![&b"MGET"[..]];
    args.extend(keys);
    let cmd = make_cmd(&args);
    group.bench_function("mget_10_keys", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"EXISTS", b"key1"]);
    group.bench_function("exists_1_key", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"EXISTS", b"key1", b"key2", b"key3"]);
    group.bench_function("exists_3_keys", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    group.finish();
}

/// Benchmark parsing connection commands
fn bench_parse_connection_commands(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_connection_commands");

    let cmd = make_cmd(&[b"PING"]);
    group.bench_function("ping_no_message", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"PING", b"hello"]);
    group.bench_function("ping_with_message", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"ECHO", b"hello world"]);
    group.bench_function("echo", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    group.finish();
}

/// Benchmark parsing cluster commands
fn bench_parse_cluster_commands(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_cluster_commands");

    let cmd = make_cmd(&[b"CLUSTER", b"SLOTS"]);
    group.bench_function("cluster_slots", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"CLUSTER", b"NODES"]);
    group.bench_function("cluster_nodes", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"CLUSTER", b"INFO"]);
    group.bench_function("cluster_info", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"CLUSTER", b"KEYSLOT", b"mykey"]);
    group.bench_function("cluster_keyslot", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"CLUSTER", b"KEYSLOT", b"{user:1000}:profile"]);
    group.bench_function("cluster_keyslot_hash_tag", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    group.finish();
}

/// Benchmark parsing admin commands
fn bench_parse_admin_commands(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_admin_commands");

    let cmd = make_cmd(&[b"READONLY"]);
    group.bench_function("readonly", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"READWRITE"]);
    group.bench_function("readwrite", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"ASKING"]);
    group.bench_function("asking", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"INFO"]);
    group.bench_function("info_no_section", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"INFO", b"replication"]);
    group.bench_function("info_with_section", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"COMMAND"]);
    group.bench_function("command", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"COMMAND", b"DOCS"]);
    group.bench_function("command_docs", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = make_cmd(&[b"COMMAND", b"DOCS", b"GET", b"SET", b"DEL"]);
    group.bench_function("command_docs_3_commands", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    group.finish();
}

/// Benchmark case insensitivity overhead
fn bench_case_insensitivity(c: &mut Criterion) {
    let mut group = c.benchmark_group("case_insensitivity");

    let cmd_upper = make_cmd(&[b"GET", b"mykey"]);
    group.bench_function("uppercase", |b| {
        b.iter(|| Command::parse(black_box(&cmd_upper)).unwrap());
    });

    let cmd_lower = make_cmd(&[b"get", b"mykey"]);
    group.bench_function("lowercase", |b| {
        b.iter(|| Command::parse(black_box(&cmd_lower)).unwrap());
    });

    let cmd_mixed = make_cmd(&[b"GeT", b"mykey"]);
    group.bench_function("mixed_case", |b| {
        b.iter(|| Command::parse(black_box(&cmd_mixed)).unwrap());
    });

    let cmd_cluster = make_cmd(&[b"cluster", b"slots"]);
    group.bench_function("cluster_lowercase", |b| {
        b.iter(|| Command::parse(black_box(&cmd_cluster)).unwrap());
    });

    group.finish();
}

/// Benchmark binary key handling
fn bench_binary_keys(c: &mut Criterion) {
    let mut group = c.benchmark_group("binary_keys");

    let binary_key = vec![0xFF, 0xFE, 0xFD, 0xFC, 0xFB, 0xFA];
    let cmd = RespValue::Array(Some(vec![
        RespValue::BulkString(Some(b"GET".to_vec().into())),
        RespValue::BulkString(Some(binary_key.clone().into())),
    ]));
    group.bench_function("get_binary_key", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    let cmd = RespValue::Array(Some(vec![
        RespValue::BulkString(Some(b"MGET".to_vec().into())),
        RespValue::BulkString(Some(b"key1".to_vec().into())),
        RespValue::BulkString(Some(binary_key.clone().into())),
        RespValue::BulkString(Some(b"key3".to_vec().into())),
    ]));
    group.bench_function("mget_mixed_keys", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap());
    });

    group.finish();
}

/// Benchmark error cases
fn bench_error_cases(c: &mut Criterion) {
    let mut group = c.benchmark_group("error_cases");

    let cmd = make_cmd(&[b"UNKNOWN"]);
    group.bench_function("unknown_command", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap_err());
    });

    let cmd = make_cmd(&[b"GET"]); // wrong args
    group.bench_function("get_wrong_args", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap_err());
    });

    let cmd = make_cmd(&[b"MGET"]); // no keys
    group.bench_function("mget_no_keys", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap_err());
    });

    let cmd = RespValue::Array(Some(vec![])); // empty array
    group.bench_function("empty_array", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap_err());
    });

    let cmd = RespValue::SimpleString("GET".to_string()); // not an array
    group.bench_function("not_array", |b| {
        b.iter(|| Command::parse(black_box(&cmd)).unwrap_err());
    });

    group.finish();
}

/// Benchmark realistic command mix
fn bench_realistic_mix(c: &mut Criterion) {
    let mut group = c.benchmark_group("realistic_command_mix");

    // Simulate a typical command distribution:
    // 60% GET, 20% MGET, 10% EXISTS, 5% CLUSTER, 5% other

    let commands = [
        make_cmd(&[b"GET", b"user:1000:profile"]),
        make_cmd(&[b"GET", b"session:abc123"]),
        make_cmd(&[b"GET", b"cache:item:567"]),
        make_cmd(&[b"MGET", b"key1", b"key2", b"key3"]),
        make_cmd(&[b"EXISTS", b"user:2000"]),
        make_cmd(&[b"CLUSTER", b"KEYSLOT", b"{user:1000}:data"]),
    ];

    group.bench_function("typical_distribution", |b| {
        let mut idx = 0;
        b.iter(|| {
            let cmd = &commands[idx % commands.len()];
            idx += 1;
            Command::parse(black_box(cmd)).unwrap()
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_parse_data_commands,
    bench_parse_connection_commands,
    bench_parse_cluster_commands,
    bench_parse_admin_commands,
    bench_case_insensitivity,
    bench_binary_keys,
    bench_error_cases,
    bench_realistic_mix,
);
criterion_main!(benches);
