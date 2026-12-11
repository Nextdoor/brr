//! Keyspace lifecycle: adding a keyspace at runtime, and removing one by
//! deleting its manifest.

use brr_integration_tests::{secs, GenOpts, TestEnv, TopologySpec};

fn products() -> GenOpts {
    GenOpts {
        num_keys: 30,
        seed: 100,
        ..GenOpts::default()
    }
}

/// A second keyspace uploaded while the cluster runs is discovered and
/// served alongside the first.
async fn keyspace_add(name: &str, topology: TopologySpec) -> anyhow::Result<()> {
    let env = TestEnv::new(name).await?;
    let users = env.generate("users", &GenOpts::default())?;
    env.upload().await?;

    let cluster = env.run_cluster(&topology).await?;
    cluster.wait_for_key(&users.keys[0].key, secs(60)).await?;
    let u = &users.keys[0];
    assert_eq!(cluster.get(&u.key).await?, Some(u.value.clone()));

    let products = env.generate("products", &products())?;
    env.upload().await?;

    let p = &products.keys[0];
    cluster.wait_for_key(&p.key, secs(120)).await?;
    assert_eq!(cluster.get(&p.key).await?, Some(p.value.clone()));

    // Original keyspace still works.
    assert_eq!(cluster.get(&u.key).await?, Some(u.value.clone()));
    Ok(())
}

/// Deleting a keyspace's manifest removes the keyspace once the removal
/// grace period passes, even while it is still being read.
async fn keyspace_remove(name: &str, topology: TopologySpec) -> anyhow::Result<()> {
    let env = TestEnv::new(name).await?;
    let users = env.generate("users", &GenOpts::default())?;
    let products = env.generate("products", &products())?;
    env.upload().await?;

    let cluster = env.run_cluster(&topology).await?;
    cluster.wait_for_key(&users.keys[0].key, secs(60)).await?;
    cluster
        .wait_for_keyspace_ready(&products.keyspace, secs(30))
        .await?;
    let p = &products.keys[0];
    assert_eq!(cluster.get(&p.key).await?, Some(p.value.clone()));

    let u = &users.keys[0];
    assert_eq!(cluster.get(&u.key).await?, Some(u.value.clone()));

    // The upload mirrors deletions, removing the remote manifest object.
    std::fs::remove_file(env.data_dir().join("manifests/products.json"))?;
    env.upload().await?;

    cluster
        .wait_for_keyspace_removed(&products.keyspace, secs(30))
        .await?;

    // Users unaffected.
    assert_eq!(cluster.get(&u.key).await?, Some(u.value.clone()));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn keyspace_add_single() -> anyhow::Result<()> {
    keyspace_add("keyspace_add_single", TopologySpec::single()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn keyspace_add_3shard() -> anyhow::Result<()> {
    keyspace_add("keyspace_add_3shard", TopologySpec::balanced(3)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn keyspace_remove_single() -> anyhow::Result<()> {
    keyspace_remove("keyspace_remove_single", TopologySpec::single()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn keyspace_remove_3shard() -> anyhow::Result<()> {
    keyspace_remove("keyspace_remove_3shard", TopologySpec::balanced(3)).await
}
