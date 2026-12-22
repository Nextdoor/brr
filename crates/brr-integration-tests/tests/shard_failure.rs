//! Shard failure: blast radius, recovery, and Kubernetes failover.

use std::collections::BTreeSet;
use std::time::Duration;

use brr_integration_tests::cluster::{
    covered_slots, distinct_primaries, info_field, is_moved, WrongReplyType,
};
use brr_integration_tests::{
    secs, skip_unless_k8s, Backend, Cluster, GenOpts, Protocol, TestEnv, TopologySpec, TOTAL_SLOTS,
};
use redis::Value;
use tokio::time::{sleep, Instant};

const SHARDS: usize = 3;

/// The value of `key` in a RESP3 map, panicking if `map` is not one.
fn map_get<'a>(map: &'a Value, key: &str) -> Option<&'a Value> {
    let Value::Map(entries) = map else {
        panic!("expected a RESP3 map: {map:?}");
    };
    entries
        .iter()
        .find(|(k, _)| is_bulk(k, key))
        .map(|(_, v)| v)
}

/// The node maps of one CLUSTER SHARDS entry.
fn entry_nodes(entry: &Value) -> &[Value] {
    match map_get(entry, "nodes") {
        Some(Value::Array(nodes)) => nodes,
        _ => panic!("CLUSTER SHARDS entry has no nodes array: {entry:?}"),
    }
}

fn node_id(node: &Value) -> String {
    match map_get(node, "id") {
        Some(Value::BulkString(id)) => String::from_utf8(id.clone()).unwrap(),
        _ => panic!("CLUSTER SHARDS node without a bulk-string id: {node:?}"),
    }
}

/// Whether `value` is the bulk string `text`: map keys and values are
/// matched by RESP type too, not through `String`'s lenient conversion.
fn is_bulk(value: &Value, text: &str) -> bool {
    matches!(value, Value::BulkString(bytes) if bytes == text.as_bytes())
}

/// The CLUSTER SHARDS entry (a RESP3 map) for shard `shard_id`, whose pods
/// are `brr-shard-<id>-<n>`: exactly one entry must hold its nodes, and it
/// must hold no other shard's.
fn shard_entry(shards: &Value, shard_id: usize) -> &Value {
    let Value::Array(entries) = shards else {
        panic!("CLUSTER SHARDS must be an array: {shards:?}");
    };
    let prefix = format!("brr-shard-{shard_id}-");
    let holding: Vec<&Value> = entries
        .iter()
        .filter(|entry| {
            entry_nodes(entry)
                .iter()
                .any(|n| node_id(n).starts_with(&prefix))
        })
        .collect();
    assert_eq!(
        holding.len(),
        1,
        "shard {shard_id}'s nodes are in {} entries: {shards:?}",
        holding.len()
    );
    assert!(
        entry_nodes(holding[0])
            .iter()
            .all(|n| node_id(n).starts_with(&prefix)),
        "shard {shard_id}'s entry holds other nodes: {shards:?}"
    );
    holding[0]
}

/// `entry` with every node's `health` set to the bulk string `health`;
/// panics if a node has no `health`, or one that is not a bulk string.
fn with_health(entry: &Value, health: &str) -> Value {
    let mut entry = entry.clone();
    let Value::Map(fields) = &mut entry else {
        unreachable!("shard_entry returns maps");
    };
    for (key, value) in fields.iter_mut() {
        if is_bulk(key, "nodes") {
            let Value::Array(nodes) = value else {
                panic!("CLUSTER SHARDS nodes must be an array: {value:?}");
            };
            for node in nodes {
                let Value::Map(node_fields) = node else {
                    panic!("CLUSTER SHARDS node must be a RESP3 map: {node:?}");
                };
                let Some((_, state)) = node_fields.iter_mut().find(|(k, _)| is_bulk(k, "health"))
                else {
                    panic!("CLUSTER SHARDS node without health");
                };
                let Value::BulkString(_) = state else {
                    panic!("health must be a bulk string: {state:?}");
                };
                *state = Value::BulkString(health.as_bytes().to_vec());
            }
        }
    }
    entry
}

/// Wait until `shard_id` reports full slot coverage for a stable window.
///
/// One `cluster_state:ok` sample is not enough in kind: while a pod is being
/// recreated the EndpointSlice watcher can converge and then regress on its
/// next poll before settling.
async fn wait_for_full_slot_coverage(
    cluster: &Cluster,
    shard_id: usize,
    timeout: Duration,
) -> anyhow::Result<()> {
    let stable_for = secs(2);
    let deadline = Instant::now() + timeout;
    let mut stable_since: Option<Instant> = None;
    let mut last_covered = None;
    let mut last_error = None;
    while Instant::now() < deadline {
        match cluster.shard(shard_id).cluster_slots().await {
            Ok(ranges) => {
                let covered = covered_slots(&ranges).len();
                last_covered = Some(covered);
                last_error = None;
                if covered == TOTAL_SLOTS {
                    let since = *stable_since.get_or_insert_with(Instant::now);
                    if since.elapsed() >= stable_for {
                        return Ok(());
                    }
                } else {
                    stable_since = None;
                }
            }
            Err(err) => {
                last_error = Some(err.to_string());
                stable_since = None;
            }
        }
        sleep(Duration::from_millis(500)).await;
    }
    cluster.dump_k8s_shard_diag(shard_id).await;
    anyhow::bail!(
        "shard {shard_id} did not keep full slot coverage within {timeout:?} \
         (last_covered={last_covered:?}, last_error={last_error:?})"
    )
}

/// Kill shard 1 of 3; shards 0 and 2 keep serving their keys.
///
/// Static (bare) topology keeps routing metadata for the configured dead
/// shard: CLUSTER SLOTS still lists it and its keys answer MOVED. Kubernetes
/// discovery drops a shard with no ready primary: its slots disappear and
/// its keys answer CLUSTERDOWN.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn shard_failure_blast_radius() -> anyhow::Result<()> {
    let env = TestEnv::new("shard_failure_blast_radius").await?;
    let td = env.generate("users", &GenOpts::default())?;
    env.upload().await?;

    let cluster = env.run_cluster(&TopologySpec::balanced(SHARDS)).await?;
    cluster.wait_for_key(&td.keys[0].key, secs(60)).await?;
    let by_shard = cluster.classify_keys_by_shard(&td.keys).await?;
    let k8s = env.backend == Backend::K8s;

    // In k8s, keep the recreated pod Not Ready; otherwise it can pass its
    // readiness probe before the topology watchers observe the outage.
    if k8s {
        cluster.shard(1).disable_readiness()?;
    }
    // Shard 1's whole CLUSTER SHARDS entry (slots, and every field of every
    // node) while it is up, so that after the outage each survivor must
    // report that same entry with only `health` changed.
    let before = if k8s {
        let shards: Value = cluster
            .shard(0)
            .query_on(Protocol::Resp3, redis::cmd("CLUSTER").arg("SHARDS"))
            .await?;
        let entry = shard_entry(&shards, 1).clone();
        assert!(!entry_nodes(&entry).is_empty(), "{shards:?}");
        // The entry is the reference for after the outage, so its slots must
        // be shard 1's ranges as CLUSTER SLOTS reports them.
        let ranges = cluster.slot_ranges_of(1).await?;
        assert!(!ranges.is_empty(), "CLUSTER SLOTS gives shard 1 no slots");
        let expected: Vec<Value> = ranges
            .iter()
            .flat_map(|&(start, end)| [Value::Int(start.into()), Value::Int(end.into())])
            .collect();
        assert_eq!(
            map_get(&entry, "slots"),
            Some(&Value::Array(expected)),
            "CLUSTER SHARDS and CLUSTER SLOTS disagree on shard 1's slots"
        );
        assert_eq!(
            entry,
            with_health(&entry, "online"),
            "shard 1 is not online before the kill"
        );
        Some(entry)
    } else {
        None
    };
    cluster.kill_shard(1);
    cluster
        .wait_for_shard_dead(1, env.by_backend(secs(30), secs(60)))
        .await?;

    // Pod readiness, not NodePort PING, in k8s: kube-proxy rules lag.
    assert!(!cluster.shard(1).is_pod_ready().await);
    assert!(cluster.shard(0).is_alive().await);
    assert!(cluster.shard(2).is_alive().await);

    let dead_slot = cluster.shard(0).keyslot(&by_shard[1][0].key).await?;

    if k8s {
        // Each surviving shard's EndpointSlice watcher converges
        // independently; wait for both to see the outage.
        for surviving in [0, 2] {
            let deadline = Instant::now() + secs(30);
            loop {
                match cluster.shard(surviving).cluster_info().await {
                    Ok(info) if info_field(&info, "cluster_state") == Some("fail") => break,
                    // A wrong reply type is a bug, not a transient state.
                    Err(err) if err.is::<WrongReplyType>() => panic!("{err}"),
                    _ => {}
                }
                if Instant::now() >= deadline {
                    cluster.dump_k8s_shard_diag(1).await;
                    panic!(
                        "shard {surviving} did not report cluster_state:fail after shard 1 died"
                    );
                }
                sleep(Duration::from_millis(500)).await;
            }
        }
        // ...and to drop the dead shard from CLUSTER SLOTS.
        let deadline = Instant::now() + secs(60);
        loop {
            let mut updated = true;
            for surviving in [0, 2] {
                let converged = cluster
                    .shard(surviving)
                    .cluster_slots()
                    .await
                    .is_ok_and(|ranges| distinct_primaries(&ranges) == SHARDS - 1);
                if !converged {
                    updated = false;
                    break;
                }
            }
            if updated {
                break;
            }
            if Instant::now() >= deadline {
                cluster.dump_k8s_shard_diag(1).await;
                panic!("topology watcher did not remove the dead shard");
            }
            sleep(secs(1)).await;
        }
        // The dead shard keeps its identity in CLUSTER SHARDS, with each node
        // reported as Valkey reports a failed node: `health` is `fail`. Read
        // as a RESP3 client, so each node entry must also be a map. (Static
        // bare topology never marks a node failed, so this is k8s only.)
        for surviving in [0, 2] {
            let shards: Value = cluster
                .shard(surviving)
                .query_on(Protocol::Resp3, redis::cmd("CLUSTER").arg("SHARDS"))
                .await?;
            let dead = shard_entry(&shards, 1);
            let expected = with_health(before.as_ref().expect("recorded in k8s"), "fail");
            assert_eq!(
                dead, &expected,
                "shard {surviving} reports the dead shard differently: {shards:?}"
            );
            // The outage changes nothing about the shards still serving.
            for alive in [0, 2] {
                let entry = shard_entry(&shards, alive);
                assert_eq!(
                    entry,
                    &with_health(entry, "online"),
                    "shard {surviving} reports live shard {alive} as not online: {shards:?}"
                );
            }
        }
    }

    for surviving in [0, 2] {
        let ranges = cluster.shard(surviving).cluster_slots().await?;
        let covered: BTreeSet<u16> = covered_slots(&ranges);
        if k8s {
            assert_eq!(distinct_primaries(&ranges), SHARDS - 1);
            assert!(!covered.contains(&dead_slot));
            assert!(!covered.is_empty() && covered.len() < TOTAL_SLOTS);
        } else {
            assert_eq!(distinct_primaries(&ranges), SHARDS);
            assert!(covered.contains(&dead_slot));
            assert_eq!(covered.len(), TOTAL_SLOTS);
        }
    }

    for e in by_shard[1].iter().take(5) {
        let err = cluster
            .shard(0)
            .get(&e.key)
            .await
            .expect_err("dead shard's key must not be served by shard 0");
        if k8s {
            assert!(
                err.to_string().contains("Hash slot not served"),
                "expected CLUSTERDOWN for key={}, got {err}",
                e.key
            );
        } else {
            assert!(
                is_moved(&err),
                "expected MOVED for key={}, got {err}",
                e.key
            );
        }
    }

    // The dead process is unreachable (bare only: in k8s the recreated pod
    // can answer through the NodePort before its endpoint is removed; the
    // service-level outage was checked via CLUSTERDOWN above).
    if !k8s {
        assert!(cluster.shard(1).get(&by_shard[1][0].key).await.is_err());
    }

    for surviving in [0, 2] {
        let info = cluster.shard(surviving).cluster_info().await?;
        if k8s {
            assert_eq!(info_field(&info, "cluster_state"), Some("fail"), "{info}");
            assert!(info_field(&info, "cluster_slots_fail").is_some(), "{info}");
        } else {
            assert_eq!(info_field(&info, "cluster_state"), Some("ok"), "{info}");
            assert_eq!(info_field(&info, "cluster_slots_fail"), Some("0"), "{info}");
        }
    }

    // Surviving shards still serve their keys directly.
    for shard_id in [0, 2] {
        for e in by_shard[shard_id].iter().take(10) {
            assert_eq!(
                cluster.shard(shard_id).get(&e.key).await?,
                Some(e.value.clone()),
                "shard={shard_id} key={}",
                e.key
            );
        }
    }
    Ok(())
}

/// Kill shard 1, bring it back, and verify it re-ingests from S3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn shard_recovery() -> anyhow::Result<()> {
    let env = TestEnv::new("shard_recovery").await?;
    let td = env.generate("users", &GenOpts::default())?;
    env.upload().await?;

    let cluster = env.run_cluster(&TopologySpec::balanced(SHARDS)).await?;
    cluster.wait_for_key(&td.keys[0].key, secs(60)).await?;
    let by_shard = cluster.classify_keys_by_shard(&td.keys).await?;

    cluster.kill_shard(1);
    cluster
        .wait_for_shard_dead(1, env.by_backend(secs(30), secs(60)))
        .await?;

    let timeout = env.by_backend(secs(60), secs(120));
    // The StatefulSet recreates a deleted pod; a bare process needs a restart.
    if env.backend == Backend::Bare {
        cluster.restart_shard(1)?;
    }
    cluster.wait_for_shard_alive(1, timeout).await?;

    // In k8s shard 0 (the first router `Cluster::get` tries) must
    // re-discover the recovered shard before its slots route again.
    if env.backend == Backend::K8s {
        wait_for_full_slot_coverage(&cluster, 0, timeout).await?;
    }
    if let Some(first) = by_shard[1].first() {
        cluster.wait_for_key(&first.key, timeout).await?;
    }

    for e in &by_shard[1] {
        assert_eq!(
            cluster.get(&e.key).await?,
            Some(e.value.clone()),
            "key={}",
            e.key
        );
    }
    for shard_id in [0, 2] {
        for e in by_shard[shard_id].iter().take(10) {
            assert_eq!(
                cluster.get(&e.key).await?,
                Some(e.value.clone()),
                "shard={shard_id} key={}",
                e.key
            );
        }
    }
    for e in &td.keys {
        assert_eq!(
            cluster.get(&e.key).await?,
            Some(e.value.clone()),
            "key={}",
            e.key
        );
    }
    Ok(())
}

/// The StatefulSet recreates a deleted pod, which re-ingests and serves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn k8s_pod_recreation() -> anyhow::Result<()> {
    if skip_unless_k8s() {
        return Ok(());
    }
    let env = TestEnv::new("k8s_pod_recreation").await?;
    let td = env.generate("users", &GenOpts::default())?;
    env.upload().await?;

    let cluster = env
        .run_cluster_with_timeout(&TopologySpec::balanced(SHARDS), secs(120))
        .await?;
    cluster.wait_for_key(&td.keys[0].key, secs(60)).await?;
    let by_shard = cluster.classify_keys_by_shard(&td.keys).await?;

    cluster.kill_shard(1);
    cluster.wait_for_shard_dead(1, secs(60)).await?;
    cluster.wait_for_shard_alive(1, secs(120)).await?;
    wait_for_full_slot_coverage(&cluster, 0, secs(120)).await?;
    if let Some(first) = by_shard[1].first() {
        cluster.wait_for_key(&first.key, secs(120)).await?;
    }

    for e in &by_shard[1] {
        assert_eq!(
            cluster.get(&e.key).await?,
            Some(e.value.clone()),
            "key={}",
            e.key
        );
    }
    let ranges = cluster.shard(0).cluster_slots().await?;
    assert_eq!(covered_slots(&ranges).len(), TOTAL_SLOTS);
    Ok(())
}

/// 3 shards x 3 pods: killing shard 1's primary promotes one of its
/// replicas and keys stay reachable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn k8s_primary_kill_failover() -> anyhow::Result<()> {
    if skip_unless_k8s() {
        return Ok(());
    }
    let env = TestEnv::new("k8s_primary_kill_failover").await?;
    let td = env.generate("users", &GenOpts::default())?;
    env.upload().await?;

    let topology = TopologySpec::balanced(SHARDS).with_replicas(2);
    let cluster = env.run_cluster_with_timeout(&topology, secs(120)).await?;
    cluster.wait_for_key(&td.keys[0].key, secs(60)).await?;

    let before = cluster.shard(0).cluster_slots().await?;
    let (primary_before, replicas_before) = cluster.endpoints_for_shard(&before, 1).await?;

    // Keep the recreated pod Not Ready, then kill the primary (ordinal 0).
    cluster.shard(1).disable_readiness()?;
    cluster.shard(1).kill_pod(0)?;

    let deadline = Instant::now() + secs(60);
    let primary_after = loop {
        // Connections through the NodePort can drop and shard 1 can vanish
        // from CLUSTER SLOTS mid-failover; both just mean "not yet".
        if let Ok(ranges) = cluster.shard(0).cluster_slots().await {
            if let Ok((primary, _)) = cluster.endpoints_for_shard(&ranges, 1).await {
                if primary != primary_before {
                    break primary;
                }
            }
        }
        if Instant::now() >= deadline {
            cluster.dump_k8s_shard_diag(1).await;
            panic!("topology watcher did not update shard 1's primary");
        }
        sleep(secs(1)).await;
    };
    assert!(
        replicas_before.contains(&primary_after),
        "new primary {primary_after:?} was not a replica ({replicas_before:?})"
    );

    // kube-proxy can lag the topology update; wait for a shard-1 key.
    let by_shard = cluster.classify_keys_by_shard(&td.keys).await?;
    if let Some(first) = by_shard[1].first() {
        cluster.wait_for_key(&first.key, secs(30)).await?;
    }
    for e in &td.keys[..20] {
        assert_eq!(
            cluster.get(&e.key).await?,
            Some(e.value.clone()),
            "key={}",
            e.key
        );
    }
    Ok(())
}

/// 3 shards x 3 pods: killing a replica leaves the primary serving and
/// CLUSTER SLOTS drops the replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn k8s_replica_kill() -> anyhow::Result<()> {
    if skip_unless_k8s() {
        return Ok(());
    }
    let env = TestEnv::new("k8s_replica_kill").await?;
    let td = env.generate("users", &GenOpts::default())?;
    env.upload().await?;

    let topology = TopologySpec::balanced(SHARDS).with_replicas(2);
    let cluster = env.run_cluster_with_timeout(&topology, secs(120)).await?;
    cluster.wait_for_key(&td.keys[0].key, secs(60)).await?;

    let before = cluster.shard(0).cluster_slots().await?;
    let (primary_before, replicas_before) = cluster.endpoints_for_shard(&before, 1).await?;
    assert_eq!(replicas_before.len(), 2);

    cluster.shard(1).disable_readiness()?;
    cluster.shard(1).kill_pod(2)?;

    let deadline = Instant::now() + secs(60);
    let primary_after = loop {
        // Transient NodePort errors just mean "not yet".
        if let Ok(ranges) = cluster.shard(0).cluster_slots().await {
            if let Ok((primary, replicas)) = cluster.endpoints_for_shard(&ranges, 1).await {
                if replicas.len() < replicas_before.len() {
                    break primary;
                }
            }
        }
        if Instant::now() >= deadline {
            cluster.dump_k8s_shard_diag(1).await;
            panic!("topology watcher did not detect the replica removal");
        }
        sleep(secs(1)).await;
    };
    assert_eq!(primary_after, primary_before);

    for e in &td.keys[..20] {
        assert_eq!(
            cluster.get(&e.key).await?,
            Some(e.value.clone()),
            "key={}",
            e.key
        );
    }
    Ok(())
}
