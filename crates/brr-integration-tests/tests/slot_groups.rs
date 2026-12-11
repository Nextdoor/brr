//! Non-default slot-group counts end to end: producer partitioning,
//! per-group store loading, slot-to-group routing, SCAN across groups, and
//! CLUSTER SLOTS coverage.

use std::collections::BTreeSet;

use brr_integration_tests::cluster::covered_slots;
use brr_integration_tests::{secs, GenOpts, TestEnv, TopologySpec, TOTAL_SLOTS};

async fn slot_group_test(
    name: &str,
    num_shards: usize,
    num_slot_groups: u32,
) -> anyhow::Result<()> {
    let env = TestEnv::new(name).await?;
    let td = env.generate(
        "users",
        &GenOpts {
            num_keys: 200,
            num_slot_groups,
            ..GenOpts::default()
        },
    )?;
    env.upload().await?;

    let topology = TopologySpec::balanced(num_shards).with_slot_groups(num_slot_groups);
    let cluster = env.run_cluster(&topology).await?;
    cluster.wait_for_key(&td.keys[0].key, secs(60)).await?;

    // GET: every key returns its value.
    for e in &td.keys {
        assert_eq!(
            cluster.get(&e.key).await?,
            Some(e.value.clone()),
            "GET {}",
            e.key
        );
    }
    assert_eq!(cluster.get("users:does_not_exist_999").await?, None);

    // EXISTS
    for e in &td.keys[..20] {
        assert!(cluster.exists(&e.key).await?, "EXISTS {}", e.key);
    }
    assert!(!cluster.exists("users:does_not_exist_999").await?);

    // SCAN across every shard returns exactly the dataset.
    let mut scanned = BTreeSet::new();
    for shard in &cluster.shards {
        let mut cursor = "0".to_string();
        loop {
            let (next, batch): (String, Vec<String>) = shard
                .query(redis::cmd("SCAN").arg(&cursor).arg("COUNT").arg(50))
                .await?;
            scanned.extend(batch);
            if next == "0" {
                break;
            }
            cursor = next;
        }
    }
    let expected: BTreeSet<String> = td.keys.iter().map(|e| e.key.clone()).collect();
    assert_eq!(
        scanned,
        expected,
        "SCAN mismatch: missing={:?}, extra={:?}",
        expected.difference(&scanned).collect::<Vec<_>>(),
        scanned.difference(&expected).collect::<Vec<_>>()
    );

    // CLUSTER SLOTS covers every slot.
    let slots = cluster.shard(0).cluster_slots().await?;
    assert_eq!(covered_slots(&slots).len(), TOTAL_SLOTS);

    // Every shard owns some keys.
    let by_shard = cluster.classify_keys_by_shard(&td.keys).await?;
    for (shard_id, owned) in by_shard.iter().enumerate() {
        assert!(
            !owned.is_empty(),
            "shard {shard_id} owns no keys; routing may be broken"
        );
    }
    Ok(())
}

/// 4 slot groups across 2 shards: each shard owns 2 groups.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn few_slot_groups() -> anyhow::Result<()> {
    slot_group_test("few_slot_groups", 2, 4).await
}

/// 128 slot groups across 2 shards: each shard owns 64 groups.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn many_slot_groups() -> anyhow::Result<()> {
    slot_group_test("many_slot_groups", 2, 128).await
}
