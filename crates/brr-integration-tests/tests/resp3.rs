//! RESP3 clients: HELLO, reply shapes, reads and MOVED, and a cluster-aware
//! client, all through the `redis` crate as a real client would.
//!
//! Each test makes its assertions on connections with an explicit protocol,
//! so they check RESP3 whatever `BRR_IT_PROTOCOL` says; only the setup
//! (starting the cluster, slot lookups) follows it. Replies are compared as
//! the `redis` crate's `Value`, never through its lenient conversions (a
//! `String` accepts a bulk, simple or verbatim string alike), so each reply's
//! RESP type is checked too. Reply bytes are compared with real Valkey by the
//! golden test, `replies_match_recorded_valkey` in
//! `crates/brr-server/src/resp_protocol_server/tests/valkey_golden.rs`; this
//! file checks that a client library decodes them as Valkey's.

use brr_integration_tests::cluster::{is_moved, text_reply};
use brr_integration_tests::{
    secs, skip_unless_bare, Backend, Cluster, GenOpts, Protocol, TestData, TestEnv, TopologySpec,
};
use redis::cluster_routing::{RoutingInfo, SingleNodeRoutingInfo};
use redis::Value;

const SHARDS: usize = 3;

/// The fields of Valkey's HELLO reply and the RESP type of each, in
/// Valkey's order (`availability_zone` follows only when one is configured,
/// which these clusters do not).
const HELLO_FIELDS: [(&str, &str); 7] = [
    ("server", "bulk"),
    ("version", "bulk"),
    ("proto", "int"),
    ("id", "int"),
    ("mode", "bulk"),
    ("role", "bulk"),
    ("modules", "array"),
];

/// The fields of a CLUSTER SHARDS entry and the RESP type of each.
const SHARDS_ENTRY_FIELDS: [(&str, &str); 2] = [("slots", "array"), ("nodes", "array")];

/// The fields of a CLUSTER SHARDS node entry and the RESP type of each, in
/// Valkey's order. `hostname` follows `endpoint` where a hostname is known
/// ([`shards_node_fields`]).
const SHARDS_NODE_FIELDS: [(&str, &str); 7] = [
    ("id", "bulk"),
    ("port", "int"),
    ("ip", "bulk"),
    ("endpoint", "bulk"),
    ("role", "bulk"),
    ("replication-offset", "int"),
    ("health", "bulk"),
];

/// [`SHARDS_NODE_FIELDS`] as `backend`'s nodes send them: Kubernetes nodes
/// have a DNS name, which they report as `hostname`; bare ones do not.
fn shards_node_fields(backend: Backend) -> Vec<(String, &'static str)> {
    let mut fields = expect_fields(&SHARDS_NODE_FIELDS);
    if backend == Backend::K8s {
        fields.insert(4, ("hostname".to_string(), "bulk"));
    }
    fields
}

async fn start(name: &str) -> anyhow::Result<(TestEnv, Cluster, TestData)> {
    let env = TestEnv::new(name).await?;
    let td = env.generate(
        "users",
        &GenOpts {
            num_keys: 100,
            ..GenOpts::default()
        },
    )?;
    env.upload().await?;
    // Every shard has all of its data before the tests read from any of
    // them: brr opens its RESP port only after its initial reconcile has
    // loaded the uploaded keyspace, and `run_cluster` waits until every
    // shard answers. The key wait is an end-to-end check on top of that.
    let cluster = env.run_cluster(&TopologySpec::balanced(SHARDS)).await?;
    cluster.wait_for_key(&td.keys[0].key, secs(60)).await?;
    Ok((env, cluster, td))
}

/// `value` as RESP2 sends it: every map, at every level, as a flat array of
/// its keys and values.
fn flatten_maps(value: Value) -> Value {
    match value {
        Value::Map(entries) => Value::Array(
            entries
                .into_iter()
                .flat_map(|(k, v)| [flatten_maps(k), flatten_maps(v)])
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.into_iter().map(flatten_maps).collect()),
        other => other,
    }
}

/// The keys and values of a RESP3 map, panicking on any other reply, or on
/// a key that is not a bulk string, which is how Valkey sends every key here.
fn map(reply: &Value) -> Vec<(String, &Value)> {
    let Value::Map(entries) = reply else {
        panic!("expected a RESP3 map, got {reply:?}");
    };
    entries
        .iter()
        .map(|(k, v)| {
            let Value::BulkString(k) = k else {
                panic!("map key must be a bulk string: {k:?} in {reply:?}");
            };
            (String::from_utf8(k.clone()).unwrap(), v)
        })
        .collect()
}

fn bulk(text: &str) -> Value {
    Value::BulkString(text.as_bytes().to_vec())
}

/// The RESP type of a reply, as the field tables above name it.
fn resp_type(value: &Value) -> &'static str {
    match value {
        Value::BulkString(_) => "bulk",
        Value::SimpleString(_) | Value::Okay => "simple",
        Value::VerbatimString { .. } => "verbatim",
        Value::Int(_) => "int",
        Value::Array(_) => "array",
        Value::Map(_) => "map",
        Value::Nil => "null",
        _ => "other",
    }
}

/// Each field's name and RESP type, in order.
fn fields(entries: &[(String, &Value)]) -> Vec<(String, &'static str)> {
    entries
        .iter()
        .map(|(k, v)| (k.clone(), resp_type(v)))
        .collect()
}

fn expect_fields(table: &[(&str, &'static str)]) -> Vec<(String, &'static str)> {
    table.iter().map(|&(k, t)| (k.to_string(), t)).collect()
}

fn get<'a>(entries: &[(String, &'a Value)], key: &str) -> &'a Value {
    entries
        .iter()
        .find_map(|(k, v)| (k == key).then_some(*v))
        .unwrap_or_else(|| panic!("no {key:?} in {entries:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn resp3_hello() -> anyhow::Result<()> {
    let (_env, cluster, _td) = start("resp3_hello").await?;
    let mut conn = cluster.shard(0).connection(Protocol::Resp3).await?;

    // The client negotiated RESP3 with its own HELLO 3; ours sees the same
    // connection: a map with Valkey's keys, proto 3, and a positive ID.
    let hello: Value = redis::cmd("HELLO").arg(3).query_async(&mut conn).await?;
    let entries = map(&hello);
    assert_eq!(fields(&entries), expect_fields(&HELLO_FIELDS), "{hello:?}");
    assert_eq!(get(&entries, "proto"), &Value::Int(3));
    assert_eq!(get(&entries, "mode"), &bulk("cluster"));
    assert_eq!(get(&entries, "role"), &bulk("master"));
    assert_eq!(get(&entries, "modules"), &Value::Array(vec![]));
    let Value::Int(id) = get(&entries, "id") else {
        panic!("HELLO id must be an integer: {hello:?}");
    };
    assert!(*id > 0, "{hello:?}");

    // A bare HELLO keeps RESP3 and the same client ID.
    let bare: Value = redis::cmd("HELLO").query_async(&mut conn).await?;
    let bare = map(&bare);
    assert_eq!(get(&bare, "proto"), &Value::Int(3));
    assert_eq!(get(&bare, "id"), &Value::Int(*id));

    // An unsupported version is a NOPROTO error (no ERR prefix), and the
    // connection stays on RESP3.
    let err = redis::cmd("HELLO")
        .arg(4)
        .query_async::<Value>(&mut conn)
        .await
        .expect_err("HELLO 4 must fail");
    assert_eq!(err.code(), Some("NOPROTO"), "{err:?}");
    let shards: Value = redis::cmd("CLUSTER")
        .arg("SHARDS")
        .query_async(&mut conn)
        .await?;
    let Value::Array(shards) = shards else {
        panic!("CLUSTER SHARDS must be an array: {shards:?}");
    };
    map(shards.first().expect("CLUSTER SHARDS lists the shards"));

    // A second connection gets a different client ID.
    let mut other = cluster.shard(0).connection(Protocol::Resp3).await?;
    let hello: Value = redis::cmd("HELLO").arg(3).query_async(&mut other).await?;
    assert_ne!(get(&map(&hello), "id"), &Value::Int(*id));
    Ok(())
}

/// CLUSTER SHARDS, CLUSTER SLOTS node metadata and COMMAND DOCS are maps on RESP3 and flat arrays on
/// RESP2; INFO, CLUSTER INFO and CLUSTER NODES are `txt` verbatim strings on
/// RESP3 and bulk strings on RESP2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn resp3_reply_shapes() -> anyhow::Result<()> {
    let (env, cluster, _td) = start("resp3_reply_shapes").await?;
    let shard = cluster.shard(0);

    let shards: Value = shard
        .query_on(Protocol::Resp3, redis::cmd("CLUSTER").arg("SHARDS"))
        .await?;
    let Value::Array(shards) = &shards else {
        panic!("CLUSTER SHARDS must be an array: {shards:?}");
    };
    assert_eq!(shards.len(), SHARDS, "{shards:?}");
    // The shard each entry describes: every shard exactly once.
    let mut described = Vec::new();
    for entry in shards {
        let entry = map(entry);
        assert_eq!(fields(&entry), expect_fields(&SHARDS_ENTRY_FIELDS));
        let Value::Array(slots) = get(&entry, "slots") else {
            unreachable!("checked above");
        };
        // The entry's nodes are one shard the harness started, and its slots
        // are that shard's ranges as CLUSTER SLOTS gives them.
        let Value::Array(nodes) = get(&entry, "nodes") else {
            unreachable!("checked above");
        };
        let mut owners: Vec<usize> = Vec::new();
        for node in nodes {
            let node = map(node);
            let (Value::BulkString(endpoint), Value::Int(port)) =
                (get(&node, "endpoint"), get(&node, "port"))
            else {
                panic!("node endpoint and port: {node:?}");
            };
            let addr = format!("{}:{port}", String::from_utf8_lossy(endpoint));
            let shard = cluster
                .shard_for_address(&addr)
                .await
                .unwrap_or_else(|| panic!("CLUSTER SHARDS names unknown node {addr}"));
            owners.push(shard.shard_id);
        }
        assert!(
            !owners.is_empty() && owners.iter().all(|&owner| owner == owners[0]),
            "{entry:?}"
        );
        let expected: Vec<Value> = cluster
            .slot_ranges_of(owners[0])
            .await?
            .iter()
            .flat_map(|&(start, end)| [Value::Int(start.into()), Value::Int(end.into())])
            .collect();
        assert!(
            !expected.is_empty(),
            "CLUSTER SLOTS gives shard {} no slots",
            owners[0]
        );
        assert_eq!(slots, &expected, "slots of shard {}", owners[0]);
        described.push(owners[0]);
        let Value::Array(nodes) = get(&entry, "nodes") else {
            panic!("nodes must be an array: {entry:?}");
        };
        // Each shard here runs one node (no replicas), so each entry must
        // list exactly that one; a repeated node would otherwise pass.
        assert_eq!(nodes.len(), 1, "{entry:?}");
        for node in nodes {
            let node = map(node);
            assert_eq!(fields(&node), shards_node_fields(env.backend));
            assert_eq!(get(&node, "role"), &bulk("master"));
            assert_eq!(get(&node, "health"), &bulk("online"));
        }
    }
    described.sort_unstable();
    assert_eq!(
        described,
        (0..SHARDS).collect::<Vec<_>>(),
        "CLUSTER SHARDS must describe each shard once: {shards:?}"
    );

    // On RESP2 the same reply, with every map, at every level, sent as a
    // flat array of keys and values.
    let resp2_shards: Value = shard
        .query_on(Protocol::Resp2, redis::cmd("CLUSTER").arg("SHARDS"))
        .await?;
    assert_eq!(resp2_shards, flatten_maps(Value::Array(shards.clone())));

    // CLUSTER SLOTS: each node is `[endpoint, port, id, metadata]`, the
    // metadata a map that holds the hostname in k8s, where the endpoint is
    // the pod IP, and nothing on bare, where no hostname is known.
    let slots: Value = shard
        .query_on(Protocol::Resp3, redis::cmd("CLUSTER").arg("SLOTS"))
        .await?;
    let Value::Array(ranges) = &slots else {
        panic!("CLUSTER SLOTS must be an array: {slots:?}");
    };
    assert!(!ranges.is_empty());
    for range in ranges {
        let Value::Array(range) = range else {
            panic!("a slot range must be an array: {range:?}");
        };
        // One node per shard, so one node per range.
        let [Value::Int(_), Value::Int(_), Value::Array(node)] = &range[..] else {
            panic!("a slot range must be [start, end, node]: {range:?}");
        };
        let [Value::BulkString(_), Value::Int(_), Value::BulkString(id), metadata] = &node[..]
        else {
            panic!("a node must be [endpoint, port, id, metadata]: {node:?}");
        };
        // A k8s node's ID is its DNS name and port.
        let id = String::from_utf8_lossy(id);
        let hostname = bulk(id.rsplit_once(':').expect("host:port node ID").0);
        let expected = match env.backend {
            Backend::K8s => vec![("hostname".to_string(), &hostname)],
            Backend::Bare => vec![],
        };
        assert_eq!(map(metadata), expected, "{node:?}");
    }
    let resp2_slots: Value = shard
        .query_on(Protocol::Resp2, redis::cmd("CLUSTER").arg("SLOTS"))
        .await?;
    assert_eq!(resp2_slots, flatten_maps(slots));

    let docs: Value = shard
        .query_on(Protocol::Resp3, redis::cmd("COMMAND").arg("DOCS"))
        .await?;
    assert_eq!(docs, Value::Map(vec![]));
    let docs: Value = shard
        .query_on(Protocol::Resp2, redis::cmd("COMMAND").arg("DOCS"))
        .await?;
    assert_eq!(docs, Value::Array(vec![]));

    for (name, cmd) in [
        ("CLUSTER NODES", redis::cmd("CLUSTER").arg("NODES").clone()),
        ("CLUSTER INFO", redis::cmd("CLUSTER").arg("INFO").clone()),
        ("INFO", redis::cmd("INFO").clone()),
    ] {
        for protocol in [Protocol::Resp3, Protocol::Resp2] {
            let text = text_reply(protocol, shard.query_on(protocol, &cmd).await?)?;
            assert!(!text.is_empty(), "{name} on {protocol:?} is empty");
            // Valkey ends INFO and CLUSTER INFO lines with CRLF; CLUSTER NODES
            // lines, the last included, end with a bare LF.
            if name == "CLUSTER NODES" {
                assert!(
                    text.ends_with('\n') && !text.contains('\r'),
                    "{name} on {protocol:?} has a line not ending in a bare LF: {text:?}"
                );
            } else {
                assert!(
                    text.ends_with("\r\n") && !text.replace("\r\n", "").contains(['\r', '\n']),
                    "{name} on {protocol:?} has a line not ending in CRLF: {text:?}"
                );
            }
        }
    }
    Ok(())
}

/// GET, MGET and EXISTS through MOVED redirects on RESP3 connections, with
/// misses decoded as nil.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn resp3_reads_follow_moved() -> anyhow::Result<()> {
    let (_env, cluster, td) = start("resp3_reads_follow_moved").await?;

    let mut moved = 0;
    for entry in td.keys.iter().take(30) {
        let cmd = redis::cmd("GET").arg(&entry.key).clone();
        let value: Value = match cluster.shard(0).query_on(Protocol::Resp3, &cmd).await {
            Ok(value) => value,
            Err(err) if is_moved(&err) => {
                moved += 1;
                let (addr, _) = err.redirect_node().expect("MOVED names a node");
                let target = cluster
                    .shard_for_address(addr)
                    .await
                    .unwrap_or_else(|| panic!("MOVED to unknown node {addr}"));
                target.query_on(Protocol::Resp3, &cmd).await?
            }
            Err(err) => return Err(err.into()),
        };
        assert_eq!(
            value,
            Value::BulkString(entry.value.clone()),
            "{}",
            entry.key
        );
    }
    assert!(
        moved > 0,
        "with {SHARDS} shards, some of 30 keys live elsewhere"
    );

    // Misses: GET and MGET reply nil, EXISTS counts nothing. A hash tag keeps
    // MGET's keys in one slot. Each command must first be redirected by a
    // shard that does not own the slot, then answered by the owner it names,
    // so a non-owner that answered for the slot itself would fail here.
    let missing = ["users:{resp3}:missing-a", "users:{resp3}:missing-b"];
    let slot = cluster.shard(0).keyslot(missing[0]).await?;
    let owner = *cluster
        .slot_to_shard_map()
        .await?
        .get(&slot)
        .expect("CLUSTER SLOTS covers every slot");
    let non_owner = cluster.shard((owner + 1) % SHARDS);
    let misses = [
        (
            redis::cmd("MGET").arg(&missing[..]).clone(),
            Value::Array(vec![Value::Nil, Value::Nil]),
        ),
        (redis::cmd("GET").arg(missing[0]).clone(), Value::Nil),
        (
            redis::cmd("EXISTS").arg(&missing[..]).clone(),
            Value::Int(0),
        ),
    ];
    for (cmd, expected) in misses {
        let err = non_owner
            .query_on::<Value>(Protocol::Resp3, &cmd)
            .await
            .expect_err("a shard that does not own the slot must redirect");
        assert!(is_moved(&err), "{err:?}");
        let (addr, moved_slot) = err.redirect_node().expect("MOVED names a node");
        assert_eq!(moved_slot, slot, "{err:?}");
        let target = cluster
            .shard_for_address(addr)
            .await
            .unwrap_or_else(|| panic!("MOVED to unknown node {addr}"));
        assert_eq!(target.shard_id, owner, "MOVED to {addr}, not the owner");
        let reply: Value = target.query_on(Protocol::Resp3, &cmd).await?;
        assert_eq!(reply, expected);
    }
    Ok(())
}

/// A cluster-aware client on RESP3 discovers the topology from brr and reads
/// every key through it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn resp3_cluster_client_routes_reads() -> anyhow::Result<()> {
    if skip_unless_bare() {
        return Ok(());
    }
    let (_env, cluster, td) = start("resp3_cluster_client_routes_reads").await?;
    let seed = cluster.shard(0);
    // redis-rs's cluster client discovers slots with CLUSTER SLOTS.
    let client = redis::cluster::ClusterClientBuilder::new(vec![format!(
        "redis://{}:{}/",
        seed.host, seed.port
    )])
    .use_protocol(Protocol::Resp3.redis())
    .connection_timeout(secs(2))
    .response_timeout(secs(2))
    .build()?;
    let mut conn = client.get_async_connection().await?;

    for entry in &td.keys {
        let value: Value = redis::cmd("GET")
            .arg(&entry.key)
            .query_async(&mut conn)
            .await?;
        assert_eq!(
            value,
            Value::BulkString(entry.value.clone()),
            "{}",
            entry.key
        );
    }
    let missing: Value = redis::cmd("GET")
        .arg("users:resp3-missing")
        .query_async(&mut conn)
        .await?;
    assert_eq!(missing, Value::Nil);

    // Reads look the same on RESP2, so prove each of the client's node
    // connections negotiated RESP3: CLUSTER INFO, sent to every node through
    // it, must come back as a verbatim string.
    for shard in &cluster.shards {
        let routing = RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress {
            host: shard.host.clone(),
            port: shard.port,
        });
        let reply = conn
            .route_command(redis::cmd("CLUSTER").arg("INFO").clone(), routing)
            .await?;
        let info = text_reply(Protocol::Resp3, reply)?;
        assert!(info.contains("cluster_state:ok"), "{info}");
    }

    // A write is refused by the server, not by the client's routing.
    let err = redis::cmd("SET")
        .arg(&td.keys[0].key)
        .arg("x")
        .query_async::<Value>(&mut conn)
        .await
        .expect_err("brr is read-only");
    assert_eq!(err.code(), Some("ERR"), "{err:?}");
    assert!(err.to_string().contains("unknown command"), "{err:?}");
    Ok(())
}
