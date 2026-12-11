use brr_protocol::parser::{parse_commands, Parser};
use bytes::BytesMut;
use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};

/// Benchmark parsing simple strings
fn bench_parse_simple_string(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_simple_string");

    let data = b"+OK\r\n";
    group.bench_function("ok", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    let data = b"+PONG\r\n";
    group.bench_function("pong", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    let long_string = format!("+{}\r\n", "a".repeat(1000));
    let data = long_string.as_bytes();
    group.throughput(Throughput::Bytes(data.len() as u64));
    group.bench_function("1kb_string", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    group.finish();
}

/// Benchmark parsing errors
fn bench_parse_error(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_error");

    let data = b"-ERR unknown command\r\n";
    group.bench_function("simple_error", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    let long_error = format!("-ERR {}\r\n", "error message ".repeat(50));
    let data = long_error.as_bytes();
    group.throughput(Throughput::Bytes(data.len() as u64));
    group.bench_function("long_error", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    group.finish();
}

/// Benchmark parsing integers
fn bench_parse_integer(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_integer");

    let data = b":0\r\n";
    group.bench_function("zero", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    let data = b":42\r\n";
    group.bench_function("small_positive", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    let data = b":-42\r\n";
    group.bench_function("small_negative", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    let data = b":9223372036854775807\r\n"; // i64::MAX
    group.bench_function("i64_max", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    let data = b":-9223372036854775808\r\n"; // i64::MIN
    group.bench_function("i64_min", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    group.finish();
}

/// Benchmark parsing bulk strings
fn bench_parse_bulk_string(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_bulk_string");

    let data = b"$-1\r\n"; // null
    group.bench_function("null", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    let data = b"$0\r\n\r\n"; // empty
    group.bench_function("empty", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    let data = b"$5\r\nhello\r\n";
    group.bench_function("small_5b", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    // 100 bytes
    let bulk = "x".repeat(100);
    let data = format!("${}\r\n{}\r\n", bulk.len(), bulk);
    let data = data.as_bytes();
    group.throughput(Throughput::Bytes(data.len() as u64));
    group.bench_function("100b", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    // 1KB
    let bulk = "x".repeat(1024);
    let data = format!("${}\r\n{}\r\n", bulk.len(), bulk);
    let data = data.as_bytes();
    group.throughput(Throughput::Bytes(data.len() as u64));
    group.bench_function("1kb", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    // 10KB
    let bulk = "x".repeat(10 * 1024);
    let data = format!("${}\r\n{}\r\n", bulk.len(), bulk);
    let data = data.as_bytes();
    group.throughput(Throughput::Bytes(data.len() as u64));
    group.bench_function("10kb", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    // 100KB
    let bulk = "x".repeat(100 * 1024);
    let data = format!("${}\r\n{}\r\n", bulk.len(), bulk);
    let data = data.as_bytes();
    group.throughput(Throughput::Bytes(data.len() as u64));
    group.bench_function("100kb", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    // Binary data
    let bulk: Vec<u8> = (0..1024).map(|i| (i % 256) as u8).collect();
    let mut data = format!("${}\r\n", bulk.len()).into_bytes();
    data.extend_from_slice(&bulk);
    data.extend_from_slice(b"\r\n");
    group.throughput(Throughput::Bytes(data.len() as u64));
    group.bench_function("1kb_binary", |b| {
        b.iter(|| Parser::parse(black_box(&data)).unwrap());
    });

    group.finish();
}

/// Benchmark parsing arrays
fn bench_parse_array(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_array");

    let data = b"*-1\r\n"; // null array
    group.bench_function("null", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    let data = b"*0\r\n"; // empty array
    group.bench_function("empty", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    // Simple array with 3 elements
    let data = b"*3\r\n$3\r\nGET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
    group.bench_function("3_elements", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    // MGET with 10 keys
    let mut mget_cmd = b"*11\r\n$4\r\nMGET\r\n".to_vec();
    for i in 0..10 {
        let key = format!("key{}", i);
        mget_cmd.extend_from_slice(format!("${}\r\n{}\r\n", key.len(), key).as_bytes());
    }
    group.bench_function("mget_10_keys", |b| {
        b.iter(|| Parser::parse(black_box(&mget_cmd)).unwrap());
    });

    // Large array with 100 elements
    let mut large_array = b"*100\r\n".to_vec();
    for i in 0..100 {
        large_array.extend_from_slice(format!(":{}\r\n", i).as_bytes());
    }
    group.bench_function("100_integers", |b| {
        b.iter(|| Parser::parse(black_box(&large_array)).unwrap());
    });

    // Nested arrays
    let data = b"*2\r\n*2\r\n:1\r\n:2\r\n*2\r\n:3\r\n:4\r\n";
    group.bench_function("nested_2x2", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    // Mixed types array
    let data = b"*5\r\n+OK\r\n-ERR\r\n:42\r\n$5\r\nhello\r\n*2\r\n:1\r\n:2\r\n";
    group.bench_function("mixed_types", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    group.finish();
}

/// Benchmark pipelining (parse_commands)
fn bench_parse_commands(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_commands");

    // Single command
    let buf = BytesMut::from(&b"*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n"[..]);
    group.bench_function("single_ping", |b| {
        b.iter(|| {
            let mut buf_copy = buf.clone();
            parse_commands(black_box(&mut buf_copy))
        });
    });

    // 5 pipelined commands
    let mut pipeline = BytesMut::new();
    for _ in 0..5 {
        pipeline.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
    }
    group.bench_function("5_gets", |b| {
        b.iter(|| {
            let mut buf_copy = pipeline.clone();
            parse_commands(black_box(&mut buf_copy))
        });
    });

    // 10 pipelined commands
    let mut pipeline = BytesMut::new();
    for _ in 0..10 {
        pipeline.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
    }
    group.bench_function("10_gets", |b| {
        b.iter(|| {
            let mut buf_copy = pipeline.clone();
            parse_commands(black_box(&mut buf_copy))
        });
    });

    // 100 pipelined commands
    let mut pipeline = BytesMut::new();
    for _ in 0..100 {
        pipeline.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
    }
    group.throughput(Throughput::Elements(100));
    group.bench_function("100_gets", |b| {
        b.iter(|| {
            let mut buf_copy = pipeline.clone();
            parse_commands(black_box(&mut buf_copy))
        });
    });

    // Mixed command pipeline
    let mut pipeline = BytesMut::new();
    pipeline.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
    pipeline.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
    pipeline.extend_from_slice(b"*3\r\n$4\r\nMGET\r\n$2\r\nk1\r\n$2\r\nk2\r\n");
    pipeline.extend_from_slice(b"*2\r\n$6\r\nEXISTS\r\n$3\r\nbar\r\n");
    pipeline.extend_from_slice(b"*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n");
    group.bench_function("5_mixed_commands", |b| {
        b.iter(|| {
            let mut buf_copy = pipeline.clone();
            parse_commands(black_box(&mut buf_copy))
        });
    });

    // Pipeline with incomplete last command
    let mut pipeline = BytesMut::new();
    for _ in 0..10 {
        pipeline.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
    }
    pipeline.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nba"); // incomplete
    group.bench_function("10_gets_plus_incomplete", |b| {
        b.iter(|| {
            let mut buf_copy = pipeline.clone();
            parse_commands(black_box(&mut buf_copy))
        });
    });

    group.finish();
}

/// Benchmark real-world command patterns
fn bench_realistic_commands(c: &mut Criterion) {
    let mut group = c.benchmark_group("realistic_commands");

    // GET command (most common)
    let data = b"*2\r\n$3\r\nGET\r\n$16\r\nuser:1000:profile\r\n";
    group.bench_function("get_with_key", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    // MGET with 5 keys
    let data = b"*6\r\n$4\r\nMGET\r\n$5\r\nkey:1\r\n$5\r\nkey:2\r\n$5\r\nkey:3\r\n$5\r\nkey:4\r\n$5\r\nkey:5\r\n";
    group.bench_function("mget_5_keys", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    // EXISTS with 3 keys
    let data = b"*4\r\n$6\r\nEXISTS\r\n$4\r\nkey1\r\n$4\r\nkey2\r\n$4\r\nkey3\r\n";
    group.bench_function("exists_3_keys", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    // CLUSTER KEYSLOT
    let data = b"*3\r\n$7\r\nCLUSTER\r\n$7\r\nKEYSLOT\r\n$11\r\n{user:1000}\r\n";
    group.bench_function("cluster_keyslot", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_parse_simple_string,
    bench_parse_error,
    bench_parse_integer,
    bench_parse_bulk_string,
    bench_parse_array,
    bench_parse_commands,
    bench_realistic_commands,
);
criterion_main!(benches);
