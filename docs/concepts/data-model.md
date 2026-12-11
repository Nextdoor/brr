# Data Model

## Why keyspaces?

Most batch-computed datasets are logically independent — user profiles, product catalogs, recommendation scores. brr models this with **keyspaces**: each keyspace is an isolated dataset with its own storage, its own manifest, and its own update cycle. When you refresh product data, user data keeps serving without interruption.

Keyspaces map naturally to batch pipeline outputs. Each Spark job or Airflow DAG produces one keyspace. This keeps the serving layer simple: brr doesn't need to understand relationships between datasets — it just serves each one independently.

## Key format

All keys include a keyspace prefix separated by `:`.

**Format:** `keyspace:raw_key`

| Full Key | Keyspace | Raw Key |
|----------|-----------|---------|
| `users:123` | `users` | `123` |
| `cache:item:456` | `cache` | `item:456` |
| `ns:key:with:colons` | `ns` | `key:with:colons` |

- The **keyspace** prefix must be non-empty UTF-8 (no `:` allowed); use simple path-safe names for producer output and local storage
- The **raw key** is everything after the first `:`
- Keys without a `:` or with an empty keyspace are rejected

## Multi-key operations

GET retrieves a single key from one keyspace. MGET and EXISTS can span multiple keyspaces only when every full key hashes to the **same hash slot**, even on a single-shard server. A shared hash tag, such as `users:{123}:profile` and `orders:{123}:latest`, ensures this. MGET preserves request order; EXISTS counts matching keys, including duplicates.

An invalid key format or keys spanning different slots fail the whole command. Unknown keyspaces behave like missing keys: GET/MGET return null and EXISTS contributes zero for those keys.

See [Valkey API](/integration/valkey-api) for the full command reference and error responses.

## Consistency

Each keyspace updates independently. During an update, different keyspaces may briefly reflect different snapshot versions. Within a single keyspace, every read returns a complete, valid value — no torn reads.

See [Consistency](/concepts/consistency) for the full model.

## Related

- [Storage](/concepts/storage) — SST file format, hash slot computation
- [Clustering](/concepts/clustering) — Shards, replicas, and slot partitioning
- [Valkey API](/integration/valkey-api) — Supported commands and error responses
- [Producer Guide](/integration/producer) — How to generate data for brr
