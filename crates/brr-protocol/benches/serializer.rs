use brr_protocol::RespValue;
use bytes::BytesMut;
use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};

/// Helper to serialize and return the buffer
fn serialize_to_vec(value: &RespValue) -> Vec<u8> {
    let mut buf = BytesMut::new();
    value.serialize_flat(&mut buf);
    buf.to_vec()
}

/// Benchmark serializing simple strings
fn bench_serialize_simple_string(c: &mut Criterion) {
    let mut group = c.benchmark_group("serialize_simple_string");

    let value = RespValue::SimpleString("OK".to_string());
    group.bench_function("ok", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    let value = RespValue::SimpleString("PONG".to_string());
    group.bench_function("pong", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    let value = RespValue::SimpleString("a".repeat(1000));
    let size = serialize_to_vec(&value).len();
    group.throughput(Throughput::Bytes(size as u64));
    group.bench_function("1kb_string", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    group.finish();
}

/// Benchmark serializing errors
fn bench_serialize_error(c: &mut Criterion) {
    let mut group = c.benchmark_group("serialize_error");

    let value = RespValue::Error("ERR unknown command".to_string());
    group.bench_function("simple_error", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    let value = RespValue::Error(format!("ERR {}", "error message ".repeat(50)));
    let size = serialize_to_vec(&value).len();
    group.throughput(Throughput::Bytes(size as u64));
    group.bench_function("long_error", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    group.finish();
}

/// Benchmark serializing integers
fn bench_serialize_integer(c: &mut Criterion) {
    let mut group = c.benchmark_group("serialize_integer");

    let value = RespValue::Integer(0);
    group.bench_function("zero", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    let value = RespValue::Integer(42);
    group.bench_function("small_positive", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    let value = RespValue::Integer(-42);
    group.bench_function("small_negative", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    let value = RespValue::Integer(i64::MAX);
    group.bench_function("i64_max", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    let value = RespValue::Integer(i64::MIN);
    group.bench_function("i64_min", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    group.finish();
}

/// Benchmark serializing bulk strings
fn bench_serialize_bulk_string(c: &mut Criterion) {
    let mut group = c.benchmark_group("serialize_bulk_string");

    let value = RespValue::BulkString(None); // null
    group.bench_function("null", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    let value = RespValue::BulkString(Some(vec![].into())); // empty
    group.bench_function("empty", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    let value = RespValue::BulkString(Some(b"hello".to_vec().into()));
    group.bench_function("small_5b", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // 100 bytes
    let value = RespValue::BulkString(Some(vec![b'x'; 100].into()));
    let size = serialize_to_vec(&value).len();
    group.throughput(Throughput::Bytes(size as u64));
    group.bench_function("100b", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // 1KB
    let value = RespValue::BulkString(Some(vec![b'x'; 1024].into()));
    let size = serialize_to_vec(&value).len();
    group.throughput(Throughput::Bytes(size as u64));
    group.bench_function("1kb", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // 10KB
    let value = RespValue::BulkString(Some(vec![b'x'; 10 * 1024].into()));
    let size = serialize_to_vec(&value).len();
    group.throughput(Throughput::Bytes(size as u64));
    group.bench_function("10kb", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // 100KB
    let value = RespValue::BulkString(Some(vec![b'x'; 100 * 1024].into()));
    let size = serialize_to_vec(&value).len();
    group.throughput(Throughput::Bytes(size as u64));
    group.bench_function("100kb", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // Binary data
    let binary: Vec<u8> = (0..1024).map(|i| (i % 256) as u8).collect();
    let value = RespValue::BulkString(Some(binary.into()));
    let size = serialize_to_vec(&value).len();
    group.throughput(Throughput::Bytes(size as u64));
    group.bench_function("1kb_binary", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    group.finish();
}

/// Benchmark serializing arrays
fn bench_serialize_array(c: &mut Criterion) {
    let mut group = c.benchmark_group("serialize_array");

    let value = RespValue::Array(None); // null array
    group.bench_function("null", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    let value = RespValue::Array(Some(vec![])); // empty array
    group.bench_function("empty", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // Array with 3 bulk strings
    let value = RespValue::Array(Some(vec![
        RespValue::BulkString(Some(b"GET".to_vec().into())),
        RespValue::BulkString(Some(b"key".to_vec().into())),
        RespValue::BulkString(Some(b"value".to_vec().into())),
    ]));
    group.bench_function("3_bulk_strings", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // MGET response with 10 values
    let values: Vec<RespValue> = (0..10)
        .map(|i| RespValue::BulkString(Some(format!("value{}", i).into_bytes().into())))
        .collect();
    let value = RespValue::Array(Some(values));
    group.bench_function("mget_10_values", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // Large array with 100 integers
    let values: Vec<RespValue> = (0..100).map(RespValue::Integer).collect();
    let value = RespValue::Array(Some(values));
    group.bench_function("100_integers", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // Nested arrays
    let value = RespValue::Array(Some(vec![
        RespValue::Array(Some(vec![RespValue::Integer(1), RespValue::Integer(2)])),
        RespValue::Array(Some(vec![RespValue::Integer(3), RespValue::Integer(4)])),
    ]));
    group.bench_function("nested_2x2", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // Mixed types array
    let value = RespValue::Array(Some(vec![
        RespValue::SimpleString("OK".to_string()),
        RespValue::Error("ERR".to_string()),
        RespValue::Integer(42),
        RespValue::BulkString(Some(b"hello".to_vec().into())),
        RespValue::Array(Some(vec![RespValue::Integer(1), RespValue::Integer(2)])),
    ]));
    group.bench_function("mixed_types", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    group.finish();
}

/// Benchmark helper methods
fn bench_helper_methods(c: &mut Criterion) {
    let mut group = c.benchmark_group("helper_methods");

    group.bench_function("ok", |b| {
        b.iter(|| serialize_to_vec(&RespValue::ok()));
    });

    group.bench_function("pong", |b| {
        b.iter(|| serialize_to_vec(&RespValue::pong()));
    });

    group.bench_function("error", |b| {
        b.iter(|| serialize_to_vec(&RespValue::error("ERR unknown command")));
    });

    group.bench_function("null", |b| {
        b.iter(|| serialize_to_vec(&RespValue::null()));
    });

    group.bench_function("null_array", |b| {
        b.iter(|| serialize_to_vec(&RespValue::null_array()));
    });

    group.bench_function("bulk_small", |b| {
        b.iter(|| serialize_to_vec(&RespValue::bulk(b"hello".to_vec())));
    });

    let large_data = vec![b'x'; 1024];
    group.throughput(Throughput::Bytes(1024));
    group.bench_function("bulk_1kb", |b| {
        b.iter(|| serialize_to_vec(&RespValue::bulk(black_box(large_data.clone()))));
    });

    group.bench_function("array_3_elements", |b| {
        b.iter(|| {
            serialize_to_vec(&RespValue::array(vec![
                RespValue::bulk(b"foo".to_vec()),
                RespValue::bulk(b"bar".to_vec()),
                RespValue::bulk(b"baz".to_vec()),
            ]))
        });
    });

    group.finish();
}

/// Benchmark realistic response patterns
fn bench_realistic_responses(c: &mut Criterion) {
    let mut group = c.benchmark_group("realistic_responses");

    // GET response (found)
    let value = RespValue::BulkString(Some(b"user data here".to_vec().into()));
    group.bench_function("get_found", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // GET response (not found)
    let value = RespValue::BulkString(None);
    group.bench_function("get_not_found", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // MGET response with 5 values (some null)
    let value = RespValue::Array(Some(vec![
        RespValue::BulkString(Some(b"value1".to_vec().into())),
        RespValue::BulkString(Some(b"value2".to_vec().into())),
        RespValue::BulkString(None),
        RespValue::BulkString(Some(b"value4".to_vec().into())),
        RespValue::BulkString(None),
    ]));
    group.bench_function("mget_5_mixed", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // EXISTS response
    let value = RespValue::Integer(3);
    group.bench_function("exists_count", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // CLUSTER SLOTS response (simplified)
    let value = RespValue::Array(Some(vec![RespValue::Array(Some(vec![
        RespValue::Integer(0),
        RespValue::Integer(16383),
        RespValue::Array(Some(vec![
            RespValue::BulkString(Some(b"127.0.0.1".to_vec().into())),
            RespValue::Integer(6379),
        ])),
    ]))]));
    group.bench_function("cluster_slots_simple", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    // Error response
    let value = RespValue::Error("ERR wrong number of arguments for 'GET' command".to_string());
    group.bench_function("command_error", |b| {
        b.iter(|| serialize_to_vec(black_box(&value)));
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_serialize_simple_string,
    bench_serialize_error,
    bench_serialize_integer,
    bench_serialize_bulk_string,
    bench_serialize_array,
    bench_helper_methods,
    bench_realistic_responses,
);
criterion_main!(benches);
