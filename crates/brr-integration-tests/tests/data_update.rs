//! Manifest version transitions: servers pick up new versions by polling.

use std::collections::BTreeSet;

use brr_integration_tests::{secs, GenOpts, TestData, TestEnv, TopologySpec};

fn version(num_keys: u64, seed: u64, version: &str) -> GenOpts {
    GenOpts {
        num_keys,
        seed,
        version: version.to_string(),
        ..GenOpts::default()
    }
}

fn key_set(td: &TestData) -> BTreeSet<String> {
    td.keys.iter().map(|e| e.key.clone()).collect()
}

/// After a v1 -> v2 update has converged: new keys exist, shared keys carry
/// v2 values (never anything but v1 or v2), and every v2 key is correct.
async fn assert_converged_to_v2(
    cluster: &brr_integration_tests::Cluster,
    v1: &TestData,
    v2: &TestData,
) -> anyhow::Result<()> {
    let (v1_keys, v2_keys) = (key_set(v1), key_set(v2));
    let new_keys: Vec<&String> = v2_keys.difference(&v1_keys).collect();
    let shared_keys: Vec<&String> = v2_keys.intersection(&v1_keys).collect();

    for key in new_keys.iter().take(5) {
        assert!(
            cluster.get(key).await?.is_some(),
            "new key {key} should appear"
        );
    }
    for key in shared_keys.iter().take(10) {
        assert_eq!(
            cluster.get(key).await?.as_deref(),
            v2.value(key),
            "key {key} should have its v2 value"
        );
    }
    for key in shared_keys.iter().take(20) {
        let val = cluster.get(key).await?;
        let val = val.as_deref();
        assert!(val.is_some(), "key {key} should not be missing");
        assert!(
            val == v1.value(key) || val == v2.value(key),
            "key {key}: got a value from neither version"
        );
    }
    for e in &v2.keys {
        assert_eq!(
            cluster.get(&e.key).await?,
            Some(e.value.clone()),
            "key={}",
            e.key
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn data_update_single() -> anyhow::Result<()> {
    let env = TestEnv::new("data_update_single").await?;
    let v1 = env.generate("users", &version(50, 42, "v1"))?;
    env.upload().await?;

    let cluster = env.run_cluster(&TopologySpec::single()).await?;
    cluster.wait_for_key(&v1.keys[0].key, secs(60)).await?;

    // v2: different seed, more keys, same data directory.
    let v2 = env.generate("users", &version(80, 999, "v2"))?;
    env.upload().await?;

    let new_key = key_set(&v2)
        .difference(&key_set(&v1))
        .next()
        .cloned()
        .expect("v2 should have keys not in v1");
    cluster
        .wait_for_key(&new_key, env.by_backend(secs(30), secs(60)))
        .await?;

    assert_converged_to_v2(&cluster, &v1, &v2).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn data_update_3shard() -> anyhow::Result<()> {
    let env = TestEnv::new("data_update_3shard").await?;
    let v1 = env.generate("users", &version(50, 42, "v1"))?;
    env.upload().await?;

    let cluster = env.run_cluster(&TopologySpec::balanced(3)).await?;
    cluster.wait_for_key(&v1.keys[0].key, secs(60)).await?;

    let v2 = env.generate("users", &version(80, 999, "v2"))?;
    env.upload().await?;

    let v1_keys = key_set(&v1);
    assert!(
        key_set(&v2).difference(&v1_keys).next().is_some(),
        "v2 should have keys not in v1"
    );

    // Polling is shard-local, so wait for one v2 value per shard, preferring
    // a key that is new in v2.
    let by_shard = cluster.classify_keys_by_shard(&v2.keys).await?;
    for owned in &by_shard {
        let probe = owned
            .iter()
            .find(|e| !v1_keys.contains(&e.key))
            .or_else(|| owned.first())
            .expect("every shard owns some v2 keys");
        cluster
            .wait_for_value(&probe.key, &probe.value, env.by_backend(secs(30), secs(60)))
            .await?;
    }

    assert_converged_to_v2(&cluster, &v1, &v2).await
}

/// v1 -> v2 -> v3 uploaded back to back: the cluster converges on v3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn rapid_successive_updates() -> anyhow::Result<()> {
    let env = TestEnv::new("rapid_successive_updates").await?;
    let v1 = env.generate("users", &version(50, 42, "v1"))?;
    env.upload().await?;

    let cluster = env.run_cluster(&TopologySpec::single()).await?;
    cluster.wait_for_key(&v1.keys[0].key, secs(60)).await?;

    env.generate("users", &version(50, 100, "v2"))?;
    env.upload().await?;
    let v3 = env.generate("users", &version(50, 200, "v3"))?;
    env.upload().await?;

    // k8s needs longer: each version is upload -> poll -> download -> serve.
    let sample = &v3.keys[0];
    cluster
        .wait_for_value(
            &sample.key,
            &sample.value,
            env.by_backend(secs(15), secs(60)),
        )
        .await?;

    for e in &v3.keys {
        assert_eq!(
            cluster.get(&e.key).await?,
            Some(e.value.clone()),
            "key={}",
            e.key
        );
    }
    Ok(())
}
