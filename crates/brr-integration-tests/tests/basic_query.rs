//! Basic query operations: GET, MGET, EXISTS, PING.

use brr_integration_tests::cluster::covered_slots;
use brr_integration_tests::{secs, GenOpts, TestEnv, TopologySpec, TOTAL_SLOTS};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn basic_query() -> anyhow::Result<()> {
    let env = TestEnv::new("basic_query").await?;
    let td = env.generate("users", &GenOpts::default())?;
    env.upload().await?;

    let cluster = env.run_cluster(&TopologySpec::single()).await?;
    cluster.wait_for_key(&td.keys[0].key, secs(60)).await?;

    // GET
    for e in &td.keys[..20] {
        assert_eq!(
            cluster.get(&e.key).await?,
            Some(e.value.clone()),
            "key={}",
            e.key
        );
    }

    // GET missing
    assert_eq!(cluster.get("users:99999999").await?, None);

    // MGET
    let first = &td.keys[0];
    let values: Vec<Option<Vec<u8>>> = cluster
        .shard(0)
        .query(redis::cmd("MGET").arg(&first.key).arg(&first.key))
        .await?;
    assert_eq!(
        values,
        vec![Some(first.value.clone()), Some(first.value.clone())]
    );

    // EXISTS
    assert!(cluster.exists(&first.key).await?);
    assert!(!cluster.exists("users:99999999").await?);

    // PING
    assert_eq!(cluster.shard(0).ping().await?, "PONG");

    // A single shard owns all 16384 slots.
    let slots = cluster.shard(0).cluster_slots().await?;
    assert_eq!(covered_slots(&slots).len(), TOTAL_SLOTS);

    // Full data coverage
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
