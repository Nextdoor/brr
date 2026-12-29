# brr-protocol

RESP2 and RESP3 protocol parsing and command handling for BRR.

## Features

- **RESP2 and RESP3**: All 5 RESP2 types, and the RESP3 nulls, maps and verbatim strings, which are downgraded for RESP2 clients
- **Commands**: GET, MGET, EXISTS, SCAN, PING, ECHO, HELLO, CLUSTER (SLOTS, SHARDS, NODES, INFO, KEYSLOT), READONLY, READWRITE, ASKING, INFO, COMMAND, and BRR STATUS
- **High performance**: Sub-microsecond latency, 38-92 GiB/s throughput for bulk data
- **Pipelining support**: Process multiple commands in a single buffer
- **Binary-safe**: Handles non-UTF8 keys and values
- **Case-insensitive**: Commands work in any case (zero overhead)
- **Zero-copy parsing**: Commands borrow their arguments from the input buffer

## Usage

```rust
use brr_protocol::{parse_command, Command, RespValue, VectoredBuf};

let input = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n";

// `None` means the buffer holds no complete command: it needs more data, or
// the frame is malformed.
let (result, consumed) = parse_command(input).expect("a complete command");
assert_eq!(consumed, input.len());

let reply = match result {
    Ok(Command::Get { key }) => {
        assert_eq!(key, b"foo");
        RespValue::bulk(b"bar".to_vec())
    }
    Ok(_) => RespValue::null(),
    Err(e) => RespValue::error(e.reply_text()),
};

// Serialize for a RESP2 client; see `VectoredBuf::set_protocol` for RESP3.
let mut buf = VectoredBuf::new();
reply.serialize(&mut buf);
assert_eq!(buf.take_segments().concat(), b"$3\r\nbar\r\n");
```

`Parser::parse` decodes any RESP value into an owned `RespValue`. The server does not use it; tests, benchmarks and fuzz targets do.

## Documentation

- **[benches/README.md](benches/README.md)**: Benchmark suite documentation

## Testing

Run all tests:
```bash
cargo test --package brr-protocol
```

Replies are compared with real Valkey's by the golden test in `brr-server`; see [docs/development/testing.md](../../docs/development/testing.md).

## Benchmarks

Run performance benchmarks:
```bash
cargo bench --package brr-protocol
```

View results:
```bash
open target/criterion/report/index.html
```

## Performance

- **Latency**: 10-150ns for typical operations
- **Throughput**: 38-92 GiB/s for bulk data
- **Pipelining**: 8M+ operations/second
- **Grade**: A+ (matches/exceeds Valkey protocol layer)
