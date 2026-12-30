use brr_protocol::{parse_command, parser::Parser, Command, RespValue};
use bytes::{Buf, BytesMut};
use iai_callgrind::{
    library_benchmark, library_benchmark_group, main, Callgrind, EventKind, LibraryBenchmarkConfig,
};
use std::hint::black_box;

// ─── Setup functions (not measured) ─────────────────────────────────────────

fn setup_get_cmd() -> Vec<u8> {
    b"*2\r\n$3\r\nGET\r\n$10\r\nuser:1000a\r\n".to_vec()
}

fn setup_bulk_1kb() -> Vec<u8> {
    let bulk = "x".repeat(1024);
    format!("${}\r\n{}\r\n", bulk.len(), bulk).into_bytes()
}

fn setup_mget_10_keys() -> Vec<u8> {
    let mut cmd = b"*11\r\n$4\r\nMGET\r\n".to_vec();
    for i in 0..10 {
        let key = format!("key{}", i);
        cmd.extend_from_slice(format!("${}\r\n{}\r\n", key.len(), key).as_bytes());
    }
    cmd
}

fn setup_mget_100_keys() -> Vec<u8> {
    let mut cmd = b"*101\r\n$4\r\nMGET\r\n".to_vec();
    for i in 0..100 {
        cmd.extend_from_slice(format!("$5\r\nkey{i:02}\r\n").as_bytes());
    }
    cmd
}

fn setup_pipeline_10() -> Vec<u8> {
    let mut pipeline = Vec::new();
    for _ in 0..10 {
        pipeline.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
    }
    pipeline
}

fn setup_mget_5_cmd() -> Vec<u8> {
    b"*6\r\n$4\r\nMGET\r\n$4\r\nkey1\r\n$4\r\nkey2\r\n$4\r\nkey3\r\n$4\r\nkey4\r\n$4\r\nkey5\r\n"
        .to_vec()
}

// ─── Benchmarks ─────────────────────────────────────────────────────────────

#[library_benchmark]
#[bench::parse_get(setup = setup_get_cmd)]
fn parse_get_command(data: Vec<u8>) {
    let (value, _) = Parser::parse(black_box(&data)).unwrap();
    let cmd = Command::parse(&value).unwrap();
    black_box(&cmd);
}

#[library_benchmark]
#[bench::bulk_1kb(setup = setup_bulk_1kb)]
fn parse_bulk_1kb(data: Vec<u8>) {
    let _ = Parser::parse(black_box(&data)).unwrap();
}

#[library_benchmark]
#[bench::mget_10(setup = setup_mget_10_keys)]
fn parse_mget_10_keys(data: Vec<u8>) {
    let _ = Parser::parse(black_box(&data)).unwrap();
}

#[library_benchmark]
#[bench::pipeline(setup = setup_pipeline_10)]
fn pipeline_10_gets(data: Vec<u8>) -> usize {
    let mut buf = BytesMut::from(black_box(data.as_slice()));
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
}

// The server's own parser. The other cases that parse use `Parser`, which the
// server does not. `parse_command` keeps its temporary argument list on the
// stack for up to 8 arguments: the short MGET fits, the long one does not. The
// CI report labels rows by these ids alone, so they must be unique.
#[library_benchmark]
#[bench::server_parse_get(setup = setup_get_cmd)]
#[bench::server_parse_mget_5(setup = setup_mget_5_cmd)]
#[bench::server_parse_mget_100(setup = setup_mget_100_keys)]
fn server_parse_command(data: Vec<u8>) {
    let (result, consumed) = parse_command(black_box(&data)).unwrap();
    assert_eq!(consumed, data.len());
    black_box(&result.unwrap());
}

#[library_benchmark]
#[bench::bulk_response()]
fn serialize_bulk_response() -> Vec<u8> {
    let value = RespValue::BulkString(Some(b"cached_value_data".to_vec().into()));
    let mut buf = BytesMut::new();
    value.serialize_flat(&mut buf);
    buf.to_vec()
}

#[library_benchmark]
#[bench::ok()]
fn serialize_ok() -> Vec<u8> {
    let mut buf = BytesMut::new();
    RespValue::ok().serialize_flat(&mut buf);
    buf.to_vec()
}

#[library_benchmark]
#[bench::get_cycle(setup = setup_get_cmd)]
fn get_request_response_cycle(data: Vec<u8>) -> Vec<u8> {
    let (value, _) = Parser::parse(black_box(&data)).unwrap();
    let _cmd = Command::parse(&value).unwrap();
    let response = RespValue::BulkString(Some(b"user_data".to_vec().into()));
    let mut buf = BytesMut::new();
    response.serialize_flat(&mut buf);
    buf.to_vec()
}

#[library_benchmark]
#[bench::mget_5(setup = setup_mget_5_cmd)]
fn mget_5_request_response_cycle(data: Vec<u8>) -> Vec<u8> {
    let (value, _) = Parser::parse(black_box(&data)).unwrap();
    let _cmd = Command::parse(&value).unwrap();
    let response = RespValue::Array(Some(vec![
        RespValue::BulkString(Some(b"val1".to_vec().into())),
        RespValue::BulkString(Some(b"val2".to_vec().into())),
        RespValue::BulkString(None),
        RespValue::BulkString(Some(b"val4".to_vec().into())),
        RespValue::BulkString(None),
    ]));
    let mut buf = BytesMut::new();
    response.serialize_flat(&mut buf);
    buf.to_vec()
}

// ─── Group and main ─────────────────────────────────────────────────────────

library_benchmark_group!(
    name = critical_path;
    benchmarks =
        parse_get_command,
        parse_bulk_1kb,
        parse_mget_10_keys,
        pipeline_10_gets,
        server_parse_command,
        serialize_bulk_response,
        serialize_ok,
        get_request_response_cycle,
        mget_5_request_response_cycle
);

main!(
    config = LibraryBenchmarkConfig::default()
        .tool(
            Callgrind::default()
                .soft_limits([(EventKind::Ir, 5.0)])
        );
    library_benchmark_groups = critical_path
);
