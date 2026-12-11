use brr_protocol::{parser::Parser, Command, RespValue};
use bytes::{Buf, BytesMut};
use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};

/// Helper to serialize and return the buffer
fn serialize_to_vec(value: &RespValue) -> Vec<u8> {
    let mut buf = BytesMut::new();
    value.serialize_flat(&mut buf);
    buf.to_vec()
}

/// Benchmark full request-response cycle: parse RESP -> parse command -> serialize response
fn bench_get_cycle(c: &mut Criterion) {
    let mut group = c.benchmark_group("get_request_response_cycle");

    // Simple GET request
    let request = b"*2\r\n$3\r\nGET\r\n$6\r\nmykey1\r\n";
    group.bench_function("parse_command_serialize_found", |b| {
        b.iter(|| {
            // Parse RESP
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            // Parse command
            let _cmd = Command::parse(&value).unwrap();
            // Simulate found value
            let response = RespValue::BulkString(Some(b"myvalue".to_vec().into()));
            // Serialize response
            serialize_to_vec(&response)
        });
    });

    group.bench_function("parse_command_serialize_not_found", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            let _cmd = Command::parse(&value).unwrap();
            let response = RespValue::BulkString(None);
            serialize_to_vec(&response)
        });
    });

    // GET with longer key
    let request = b"*2\r\n$3\r\nGET\r\n$32\r\nuser:1000:profile:settings:data\r\n";
    group.bench_function("long_key_cycle", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            let _cmd = Command::parse(&value).unwrap();
            let response = RespValue::BulkString(Some(b"user data".to_vec().into()));
            serialize_to_vec(&response)
        });
    });

    group.finish();
}

/// Benchmark MGET request-response cycle
fn bench_mget_cycle(c: &mut Criterion) {
    let mut group = c.benchmark_group("mget_request_response_cycle");

    // MGET with 3 keys
    let request = b"*4\r\n$4\r\nMGET\r\n$4\r\nkey1\r\n$4\r\nkey2\r\n$4\r\nkey3\r\n";
    group.bench_function("3_keys_all_found", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            let _cmd = Command::parse(&value).unwrap();
            let response = RespValue::Array(Some(vec![
                RespValue::BulkString(Some(b"val1".to_vec().into())),
                RespValue::BulkString(Some(b"val2".to_vec().into())),
                RespValue::BulkString(Some(b"val3".to_vec().into())),
            ]));
            serialize_to_vec(&response)
        });
    });

    group.bench_function("3_keys_mixed_results", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            let _cmd = Command::parse(&value).unwrap();
            let response = RespValue::Array(Some(vec![
                RespValue::BulkString(Some(b"val1".to_vec().into())),
                RespValue::BulkString(None),
                RespValue::BulkString(Some(b"val3".to_vec().into())),
            ]));
            serialize_to_vec(&response)
        });
    });

    // MGET with 10 keys
    let mut request = BytesMut::from(&b"*11\r\n$4\r\nMGET\r\n"[..]);
    for i in 0..10 {
        let key = format!("key{}", i);
        request.extend_from_slice(format!("${}\r\n{}\r\n", key.len(), key).as_bytes());
    }
    let request = request.freeze();

    group.bench_function("10_keys_all_found", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(&request)).unwrap();
            let _cmd = Command::parse(&value).unwrap();
            let response = RespValue::Array(Some(
                (0..10)
                    .map(|i| RespValue::BulkString(Some(format!("value{}", i).into_bytes().into())))
                    .collect(),
            ));
            serialize_to_vec(&response)
        });
    });

    group.finish();
}

/// Benchmark EXISTS request-response cycle
fn bench_exists_cycle(c: &mut Criterion) {
    let mut group = c.benchmark_group("exists_request_response_cycle");

    let request = b"*2\r\n$6\r\nEXISTS\r\n$4\r\nkey1\r\n";
    group.bench_function("1_key", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            let _cmd = Command::parse(&value).unwrap();
            let response = RespValue::Integer(1);
            serialize_to_vec(&response)
        });
    });

    let request = b"*4\r\n$6\r\nEXISTS\r\n$4\r\nkey1\r\n$4\r\nkey2\r\n$4\r\nkey3\r\n";
    group.bench_function("3_keys", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            let _cmd = Command::parse(&value).unwrap();
            let response = RespValue::Integer(2);
            serialize_to_vec(&response)
        });
    });

    group.finish();
}

/// Benchmark PING/ECHO cycles
fn bench_connection_cycles(c: &mut Criterion) {
    let mut group = c.benchmark_group("connection_request_response_cycle");

    let request = b"*1\r\n$4\r\nPING\r\n";
    group.bench_function("ping", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            let _cmd = Command::parse(&value).unwrap();
            let response = RespValue::pong();
            serialize_to_vec(&response)
        });
    });

    let request = b"*2\r\n$4\r\nECHO\r\n$11\r\nhello world\r\n";
    group.bench_function("echo", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            let _cmd = Command::parse(&value).unwrap();
            let response = RespValue::BulkString(Some(b"hello world".to_vec().into()));
            serialize_to_vec(&response)
        });
    });

    group.finish();
}

/// Benchmark CLUSTER command cycles
fn bench_cluster_cycles(c: &mut Criterion) {
    let mut group = c.benchmark_group("cluster_request_response_cycle");

    let request = b"*2\r\n$7\r\nCLUSTER\r\n$5\r\nSLOTS\r\n";
    group.bench_function("cluster_slots", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            let _cmd = Command::parse(&value).unwrap();
            // Simplified CLUSTER SLOTS response
            let response = RespValue::Array(Some(vec![RespValue::Array(Some(vec![
                RespValue::Integer(0),
                RespValue::Integer(16383),
                RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(b"127.0.0.1".to_vec().into())),
                    RespValue::Integer(6379),
                ])),
            ]))]));
            serialize_to_vec(&response)
        });
    });

    let request = b"*3\r\n$7\r\nCLUSTER\r\n$7\r\nKEYSLOT\r\n$11\r\n{user:1000}\r\n";
    group.bench_function("cluster_keyslot", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            let _cmd = Command::parse(&value).unwrap();
            let response = RespValue::Integer(1649);
            serialize_to_vec(&response)
        });
    });

    group.finish();
}

/// Benchmark error handling cycles
fn bench_error_cycles(c: &mut Criterion) {
    let mut group = c.benchmark_group("error_request_response_cycle");

    let request = b"*1\r\n$7\r\nUNKNOWN\r\n";
    group.bench_function("unknown_command", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            let _err = Command::parse(&value).unwrap_err();
            let response = RespValue::error("ERR unknown command 'UNKNOWN'");
            serialize_to_vec(&response)
        });
    });

    let request = b"*1\r\n$3\r\nGET\r\n"; // wrong args
    group.bench_function("wrong_args", |b| {
        b.iter(|| {
            let (value, _) = Parser::parse(black_box(request)).unwrap();
            let _err = Command::parse(&value).unwrap_err();
            let response = RespValue::error("ERR wrong number of arguments for 'GET' command");
            serialize_to_vec(&response)
        });
    });

    group.finish();
}

/// Benchmark pipelining end-to-end
fn bench_pipeline_end_to_end(c: &mut Criterion) {
    let mut group = c.benchmark_group("pipeline_end_to_end");

    // Pipeline of 5 GET commands
    let mut pipeline = BytesMut::new();
    for i in 0..5 {
        let key = format!("key{}", i);
        pipeline.extend_from_slice(b"*2\r\n$3\r\nGET\r\n");
        pipeline.extend_from_slice(format!("${}\r\n{}\r\n", key.len(), key).as_bytes());
    }
    let pipeline_bytes = pipeline.freeze();

    group.throughput(Throughput::Elements(5));
    group.bench_function("5_gets", |b| {
        b.iter(|| {
            let mut buf = BytesMut::from(black_box(&pipeline_bytes[..]));
            let mut responses = Vec::new();

            // Parse all commands
            while !buf.is_empty() {
                match Parser::parse(&buf) {
                    Ok((value, consumed)) => {
                        buf.advance(consumed);
                        if let Ok(_cmd) = Command::parse(&value) {
                            // Simulate response
                            let response = RespValue::BulkString(Some(b"value".to_vec().into()));
                            responses.push(serialize_to_vec(&response));
                        }
                    }
                    Err(_) => break,
                }
            }
            responses
        });
    });

    // Mixed command pipeline
    let mut pipeline = BytesMut::new();
    pipeline.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
    pipeline.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
    pipeline.extend_from_slice(b"*3\r\n$4\r\nMGET\r\n$2\r\nk1\r\n$2\r\nk2\r\n");
    pipeline.extend_from_slice(b"*2\r\n$6\r\nEXISTS\r\n$3\r\nbar\r\n");
    pipeline.extend_from_slice(b"*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n");
    let pipeline_bytes = pipeline.freeze();

    group.throughput(Throughput::Elements(5));
    group.bench_function("5_mixed_commands", |b| {
        b.iter(|| {
            let mut buf = BytesMut::from(black_box(&pipeline_bytes[..]));
            let mut responses = Vec::new();

            while !buf.is_empty() {
                match Parser::parse(&buf) {
                    Ok((value, consumed)) => {
                        buf.advance(consumed);
                        if let Ok(cmd) = Command::parse(&value) {
                            let response = match cmd {
                                Command::Ping { .. } => RespValue::pong(),
                                Command::Get { .. } => {
                                    RespValue::BulkString(Some(b"val".to_vec().into()))
                                }
                                Command::MGet { .. } => RespValue::Array(Some(vec![
                                    RespValue::BulkString(Some(b"v1".to_vec().into())),
                                    RespValue::BulkString(Some(b"v2".to_vec().into())),
                                ])),
                                Command::Exists { .. } => RespValue::Integer(1),
                                Command::Echo { message } => {
                                    RespValue::BulkString(Some(message.to_vec().into()))
                                }
                                _ => RespValue::ok(),
                            };
                            responses.push(serialize_to_vec(&response));
                        }
                    }
                    Err(_) => break,
                }
            }
            responses
        });
    });

    group.finish();
}

/// Benchmark throughput with varying payload sizes
fn bench_throughput_by_size(c: &mut Criterion) {
    let mut group = c.benchmark_group("throughput_by_payload_size");

    for size in &[100, 1024, 10_240, 102_400] {
        let payload = vec![b'x'; *size];
        let request = format!("*2\r\n$3\r\nGET\r\n${}\r\n", size);
        let mut request_bytes = request.into_bytes();
        request_bytes.extend_from_slice(&payload);
        request_bytes.extend_from_slice(b"\r\n");

        group.throughput(Throughput::Bytes(*size as u64));
        group.bench_with_input(BenchmarkId::from_parameter(size), size, |b, _| {
            b.iter(|| {
                let (value, _) = Parser::parse(black_box(&request_bytes)).unwrap();
                let _cmd = Command::parse(&value).unwrap();
                let response = RespValue::BulkString(Some(payload.clone().into()));
                serialize_to_vec(&response)
            });
        });
    }

    group.finish();
}

/// Benchmark realistic workload simulation
fn bench_realistic_workload(c: &mut Criterion) {
    let mut group = c.benchmark_group("realistic_workload");

    // Simulate a realistic mix:
    // 60% GET (small keys), 20% MGET (2-5 keys), 10% EXISTS, 5% CLUSTER, 5% PING
    let requests = [
        b"*2\r\n$3\r\nGET\r\n$10\r\nuser:1000a\r\n".to_vec(),
        b"*2\r\n$3\r\nGET\r\n$12\r\nsession:abc1\r\n".to_vec(),
        b"*2\r\n$3\r\nGET\r\n$10\r\ncache:item\r\n".to_vec(),
        b"*3\r\n$4\r\nMGET\r\n$4\r\nkey1\r\n$4\r\nkey2\r\n".to_vec(),
        b"*2\r\n$6\r\nEXISTS\r\n$9\r\nuser:2000\r\n".to_vec(),
        b"*3\r\n$7\r\nCLUSTER\r\n$7\r\nKEYSLOT\r\n$11\r\n{user:1000}\r\n".to_vec(),
        b"*1\r\n$4\r\nPING\r\n".to_vec(),
    ];

    group.bench_function("mixed_workload", |b| {
        let mut idx = 0;
        b.iter(|| {
            let request = &requests[idx % requests.len()];
            idx += 1;

            let (value, _) = Parser::parse(black_box(request)).unwrap();
            let cmd = Command::parse(&value).unwrap();

            let response = match cmd {
                Command::Get { .. } => RespValue::BulkString(Some(b"cached_value".to_vec().into())),
                Command::MGet { keys } => {
                    let values: Vec<_> = keys
                        .iter()
                        .map(|_| RespValue::BulkString(Some(b"val".to_vec().into())))
                        .collect();
                    RespValue::Array(Some(values))
                }
                Command::Exists { .. } => RespValue::Integer(1),
                Command::ClusterKeyslot { .. } => RespValue::Integer(1649),
                Command::Ping { .. } => RespValue::pong(),
                _ => RespValue::ok(),
            };

            serialize_to_vec(&response)
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_get_cycle,
    bench_mget_cycle,
    bench_exists_cycle,
    bench_connection_cycles,
    bench_cluster_cycles,
    bench_error_cycles,
    bench_pipeline_end_to_end,
    bench_throughput_by_size,
    bench_realistic_workload,
);
criterion_main!(benches);
