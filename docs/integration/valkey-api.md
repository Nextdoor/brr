# Valkey API

Brr exposes a read-only Valkey-compatible API via RESP2 (default) or negotiated RESP3, serving queries on top of asynchronous, eagerly loaded storage snapshots.

## Namespacing

All keys include a keyspace prefix. To access key `mykey` in keyspace `users`:

```
GET users:mykey
```

The first `:` separates keyspace from key. See [Data Model](../concepts/data-model.md) for full key format details.

## Hash Tags

Brr supports Valkey hash tags for co-locating related keys on the same shard. If a key contains `{...}` with non-empty content, only the content between the first `{` and the first `}` is hashed for slot computation. MGET and multi-key EXISTS require the same slot, not just the same shard. Shared hash tags satisfy that requirement; the request must still reach the owning shard. See [Storage](/concepts/storage) for the full hash slot algorithm and examples.

## Protocol Support

- **RESP2 protocol (default):** Widely supported by all Valkey clients; used unless RESP3 is negotiated
- **RESP3 protocol:** Negotiated via the `HELLO` command; null values use `_\r\n`, map-shaped replies such as `HELLO` use the map type, and text replies such as `INFO` are `txt` verbatim strings. As in Valkey, RESP2 clients get `$-1` for those nulls, a flat key-value array for those maps, and bulk strings for that text

## Supported Commands

| Command | Format | Response | Notes |
|---------|--------|----------|-------|
| `GET key` | Single key lookup | Bulk string or null | Core read operation |
| `MGET key [key...]` | Multi-key lookup | Array of bulk strings/nulls | All keys must hash to the same slot |
| `EXISTS key [key...]` | Check existence | Integer (count of existing) | Same-slot keys only; counts duplicates |
| `SCAN cursor [MATCH pattern] [COUNT count]` | Local key iteration | Cursor and array of full keys | Node-local; COUNT is a hint |
| `PING [message]` | Health check | "PONG" or echo of message | Connection test |
| `ECHO message` | Echo back | Bulk string | Testing |
| `CLUSTER SLOTS` | Slot mapping | Nested array; each node ends with a metadata map (flat array on RESP2) | Client routing |
| `CLUSTER SHARDS` | Shard membership | Array of shard maps (flat arrays on RESP2) | Roles, health (`online` or `fail`), and slot ranges |
| `CLUSTER NODES` | Cluster state | Verbatim string on RESP3, bulk string on RESP2 (space-separated lines) | Admin/debugging |
| `CLUSTER INFO` | Cluster stats | Verbatim string on RESP3, bulk string on RESP2 | Health monitoring |
| `CLUSTER KEYSLOT key` | Compute slot | Integer | Debugging |
| `READONLY` | Enable replica reads | "OK" | Compatibility no-op; does not change server routing |
| `READWRITE` | Disable replica reads | "OK" | Compatibility no-op; does not change server routing |
| `ASKING` | Prepare for redirect | "OK" | Compatibility no-op; does not change server routing |
| `INFO [section]` | Server info | Verbatim string on RESP3, bulk string on RESP2 | Monitoring |
| `COMMAND` | Command metadata | Array | Client compatibility |
| `COMMAND DOCS [cmd...]` | Command docs | Empty map (empty array on RESP2) | Client compatibility |
| `HELLO [protover]` | Protocol negotiation | Map (RESP3) or array (RESP2) | Switches to RESP3 when `protover` is 3 and back with 2; without `protover`, keeps the current protocol |
| `BRR STATUS` | Cluster status | JSON bulk string | Keyspace states, update progress |

## Unsupported Command Handling

- Unknown commands: `-ERR unknown command '<cmd>'`
- Unsupported writes (e.g., SET, DEL, LPUSH) also return `-ERR unknown command '<cmd>'`.

## Error Responses

| Condition | Response |
|-----------|----------|
| Unknown command | `-ERR unknown command '<cmd>'` |
| Wrong argument count | `-ERR wrong number of arguments for '<cmd>' command` |
| Missing keyspace delimiter | `-ERR invalid key format: missing keyspace prefix` |
| Empty keyspace (key starts with `:`) | `-ERR invalid key format: empty keyspace` |
| Unknown keyspace | Miss: null for GET/MGET, zero contribution for EXISTS |
| Multi-key request spans slots | `-CROSSSLOT Keys in request don't hash to the same slot` |
| Key on wrong shard | `-MOVED <slot> <host>:<port>` |
| Owning slot has no available routing target | `-CLUSTERDOWN Hash slot not served` |

## Related

- [Data Model](../concepts/data-model.md) — Key format and keyspace routing
- [Client Guide](client-guide.md) — Connection patterns for Valkey clients
- [RespProtocolServer Spec](https://github.com/Nextdoor/brr/blob/main/docs/specs/resp-protocol-server.md) — Connection limits and pipelining details
