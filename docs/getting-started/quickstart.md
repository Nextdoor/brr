# Quickstart

Get brr running locally in under 5 minutes.

## 1. Generate test data

Generate a sample dataset using the tools image (no Rust toolchain required):

```bash
mkdir -p /tmp/brr-data
docker run --rm --user "$(id -u):$(id -g)" \
  -v /tmp/brr-data:/data --entrypoint /usr/local/bin/brr-testgen \
  ghcr.io/nextdoor/brr-tools:latest \
  --keyspace demo \
  --num-keys 10000 \
  --num-slot-groups 64 \
  --output-dir /data
```

This creates SST files under `/tmp/brr-data/demo/` and a manifest at
`/tmp/brr-data/manifests/demo.json`. Keep the container mount at `/data` in
both steps: the manifest contains absolute `file:///data/...` SST URLs.

::: details Building from source instead
From the repository root with its direnv/Nix environment loaded, build and run
`brr-testgen` directly. For the Docker server below, mount the generated directory
at `/tmp/brr-data` (`-v /tmp/brr-data:/tmp/brr-data`), set `data_dir` to
`/tmp/brr-data/brr-store`, and use `file:///tmp/brr-data/manifests` as `manifest_path`,
because this variant embeds host paths in the manifest:
```bash
direnv exec . cargo build --release -p brr-testgen
direnv exec . ./target/release/brr-testgen \
  --keyspace demo \
  --num-keys 10000 \
  --num-slot-groups 64 \
  --output-dir /tmp/brr-data
```
:::

## 2. Start brr

Pull the image from GitHub Container Registry and run it against the generated data:

```bash
docker run --rm -i --user "$(id -u):$(id -g)" \
  -p 6379:6379 -p 8080:8080 \
  -v /tmp/brr-data:/data \
  ghcr.io/nextdoor/brr:latest \
  /dev/stdin <<'EOF'
shard_id = 0

[server]
bind = "0.0.0.0:6379"

[status]
bind = "0.0.0.0:8080"

[storage]
manifest_path = "file:///data/manifests"
data_dir = "/data/brr-store"
poll_interval_secs = 30
EOF
```

Wait for `curl -fsS http://localhost:8080/startup` to return `OK` after the
initial SST load completes.

## 3. Verify

Connect with any Valkey client:

```bash
# Health check
redis-cli PING
# → PONG

# Cluster info
redis-cli CLUSTER INFO
# → cluster_state:ok

# Read a key (keys are prefixed with the keyspace name)
redis-cli GET "demo:0"
```

## 4. Query data

brr supports GET, MGET, and EXISTS:

```bash
# Single key
redis-cli GET "demo:42"

# MGET requires every key to hash to the same slot. Generated keys carry no
# hash tag, so a repeated key is the simplest same-slot example here.
redis-cli MGET "demo:1" "demo:1"

# Read arbitrary keys with separate commands
redis-cli GET "demo:2"
redis-cli GET "demo:3"

# Check existence
redis-cli EXISTS "demo:999"
```

## What just happened?

1. `brr-testgen` generated SST files (RocksDB format) and a manifest describing them
2. brr loaded the manifest, ingested the SST files to local storage, and started serving
3. You queried data using standard Valkey commands — no special client needed

In production, your batch pipeline (Spark, Airflow, etc.) replaces `brr-testgen` and publishes to S3 instead of a local directory. See the [Producer Guide](/integration/producer) for details.

## Next steps

- [Configuration](/getting-started/configuration) — Full config reference
- [Architecture](/concepts/architecture) — How the system works
- [Kubernetes](/getting-started/kubernetes) — Deploy to K8s
- [Valkey API](/integration/valkey-api) — Supported commands
