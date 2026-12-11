# brr-valkey-loader

Load BRR test data into Valkey for benchmarking comparison.

## Overview

This tool reads a BRR keyspace manifest and its associated SST files, then loads all key-value pairs into a Valkey instance. This enables apples-to-apples performance comparisons between BRR and Valkey.

## Usage

```bash
# Generate test data with brr-testgen
brr-testgen -o /tmp/testdata -n benchmark -k 1000000 -s 1

# Load into Valkey
brr-valkey-loader -m /tmp/testdata/manifests/benchmark.json -r redis://127.0.0.1:6379 --flush --measure-memory
```

## Options

```
Options:
  -m, --manifest <MANIFEST>    Path to the keyspace manifest JSON file
  -r, --valkey-url <VALKEY_URL>  Valkey URL [default: redis://127.0.0.1:6379]
  -d, --db <DB>                Valkey database number [default: 0]
  -b, --batch-size <SIZE>      Batch size for pipeline operations [default: 1000]
      --flush                  Flush the Valkey database before loading
      --measure-memory         Report Valkey memory usage after loading
  -h, --help                   Print help
```

## Benchmarking Flow

1. **Generate test data:**
   ```bash
   brr-testgen -o /tmp/testdata -n bench -k 1000000 -s 1 --seed 42
   ```

2. **Start BRR server and load data:**
   ```bash
   brr --config config.json  # config points to /tmp/testdata/manifests/
   ```

3. **Benchmark BRR with memtier:**
   ```bash
   # Keys are formatted as "bench:1", "bench:2", ..., "bench:999999"
   # Note: memtier requires key-minimum >= 1
   memtier_benchmark -s 127.0.0.1 -p 6379 \
     --key-prefix="bench:" \
     --key-minimum=1 \
     --key-maximum=999999 \
     --ratio=0:1 \
     -n 100000 \
     --key-pattern=R:R
   ```

4. **Start Valkey:**
   ```bash
   valkey-server --port 6380
   ```

5. **Load data into Valkey:**
   ```bash
   brr-valkey-loader -m /tmp/testdata/manifests/bench.json -r redis://127.0.0.1:6380 --flush --measure-memory
   ```

6. **Benchmark Valkey with memtier:**
   ```bash
   memtier_benchmark -s 127.0.0.1 -p 6380 \
     --key-prefix="bench:" \
     --key-minimum=1 \
     --key-maximum=999999 \
     --ratio=0:1 \
     -n 100000 \
     --key-pattern=R:R
   ```

## Key Format

Keys are stored in a format compatible with memtier-benchmark:
- SST files contain raw numeric keys: `0`, `1`, `2`, ...
- Valkey/BRR keys have keyspace prefix: `keyspace:0`, `keyspace:1`, ...

This allows using memtier's `--key-prefix` option to match the exact key format.

## Notes

- Currently supports single-shard manifests only
- Uses Valkey pipelining for efficient bulk loading
- Only supports `file://` URLs in manifests (local files)
- Keys are prefixed with keyspace when loading into Valkey
