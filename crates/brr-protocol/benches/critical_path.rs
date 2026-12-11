use brr_protocol::{parser::Parser, Command, RespValue};
use bytes::{Buf, BytesMut};
use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};

/// Helper to serialize and return the buffer
fn serialize_to_vec(value: &RespValue) -> Vec<u8> {
    let mut buf = BytesMut::new();
    value.serialize_flat(&mut buf);
    buf.to_vec()
}

/// Critical Path Benchmarks - These represent the most common hot paths
/// and should be monitored for performance regressions in CI
/// Most common operation: Parse GET command
fn bench_parse_get_command(c: &mut Criterion) {
    let data = b"*2\r\n$3\r\nGET\r\n$10\r\nuser:1000a\r\n";

    c.bench_function("critical/parse_get_command", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(data)).unwrap();
            let cmd = Command::parse(&value).unwrap();
            black_box(&cmd);
        });
    });
}

/// Common bulk data: Parse 1KB bulk string
fn bench_parse_bulk_1kb(c: &mut Criterion) {
    let bulk = "x".repeat(1024);
    let data = format!("${}\r\n{}\r\n", bulk.len(), bulk);
    let data = data.as_bytes();

    let mut group = c.benchmark_group("critical");
    group.throughput(Throughput::Bytes(data.len() as u64));
    group.bench_function("parse_bulk_1kb", |b| {
        b.iter(|| Parser::parse(black_box(data)).unwrap());
    });
    group.finish();
}

/// Critical for batching: Parse MGET with 10 keys
fn bench_parse_mget_10_keys(c: &mut Criterion) {
    let mut mget_cmd = b"*11\r\n$4\r\nMGET\r\n".to_vec();
    for i in 0..10 {
        let key = format!("key{}", i);
        mget_cmd.extend_from_slice(format!("${}\r\n{}\r\n", key.len(), key).as_bytes());
    }

    c.bench_function("critical/parse_mget_10_keys", |b| {
        b.iter(|| Parser::parse(black_box(&mget_cmd)).unwrap());
    });
}

/// High-throughput scenario: Pipelined commands
fn bench_pipeline_10_gets(c: &mut Criterion) {
    let mut pipeline = BytesMut::new();
    for _ in 0..10 {
        pipeline.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
    }

    let mut group = c.benchmark_group("critical");
    group.throughput(Throughput::Elements(10));
    group.bench_function("pipeline_10_gets", |b| {
        b.iter(|| {
            let mut buf = BytesMut::from(black_box(&pipeline[..]));
            let mut count = 0;
            while !buf.is_empty() {
                match Parser::parse(&buf) {
                    Ok((_, consumed)) => {
                        buf.advance(consumed);
                        count += 1;
                    }
                    Err(_) => break,
                }
            }
            count
        });
    });
    group.finish();
}

/// Common response: Serialize bulk string response
fn bench_serialize_bulk_response(c: &mut Criterion) {
    let value = RespValue::BulkString(Some(b"cached_value_data".to_vec().into()));

    c.bench_function("critical/serialize_bulk_response", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });
}

/// Most common response: Serialize simple OK
fn bench_serialize_ok(c: &mut Criterion) {
    c.bench_function("critical/serialize_ok", |b| {
        b.iter(|| serialize_to_vec(&RespValue::ok()));
    });
}

/// End-to-end: Full GET request-response cycle
fn bench_get_cycle(c: &mut Criterion) {
    let request = b"*2\r\n$3\r\nGET\r\n$10\r\nuser:1000a\r\n";

    c.bench_function("critical/get_request_response_cycle", |b| {
        b.iter(|| {
            // Parse RESP
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            // Parse command
            let _cmd = Command::parse(&value).unwrap();
            // Simulate found value and serialize response
            let response = RespValue::BulkString(Some(b"user_data".to_vec().into()));
            serialize_to_vec(&response)
        });
    });
}

/// End-to-end: MGET with 5 keys
fn bench_mget_5_cycle(c: &mut Criterion) {
    let request = b"*6\r\n$4\r\nMGET\r\n$4\r\nkey1\r\n$4\r\nkey2\r\n$4\r\nkey3\r\n$4\r\nkey4\r\n$4\r\nkey5\r\n";

    c.bench_function("critical/mget_5_request_response_cycle", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            let _cmd = Command::parse(&value).unwrap();
            // Simulate response with mixed found/not found
            let response = RespValue::Array(Some(vec![
                RespValue::BulkString(Some(b"val1".to_vec().into())),
                RespValue::BulkString(Some(b"val2".to_vec().into())),
                RespValue::BulkString(None),
                RespValue::BulkString(Some(b"val4".to_vec().into())),
                RespValue::BulkString(None),
            ]));
            serialize_to_vec(&response)
        });
    });
}

criterion_group!(
    critical_path_benches,
    bench_parse_get_command,
    bench_parse_bulk_1kb,
    bench_parse_mget_10_keys,
    bench_pipeline_10_gets,
    bench_serialize_bulk_response,
    bench_serialize_ok,
    bench_get_cycle,
    bench_mget_5_cycle,
);
criterion_main!(critical_path_benches);
