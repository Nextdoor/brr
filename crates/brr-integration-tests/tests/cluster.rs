//! Cluster protocol: CLUSTER SLOTS, NODES, KEYSLOT, and MOVED redirects.

use std::collections::BTreeSet;
use std::net::IpAddr;

use brr_integration_tests::cluster::{covered_slots, is_moved};
use brr_integration_tests::{secs, Backend, GenOpts, TestEnv, TopologySpec, TOTAL_SLOTS};

const SHARDS: usize = 3;

fn opts() -> GenOpts {
    GenOpts {
        num_keys: 100,
        ..GenOpts::default()
    }
}

/// DNS name of each shard's primary pod in k8s. brr advertises the pod IP
/// and reports this name as `hostname` metadata.
fn k8s_pod_dns(shard_id: usize) -> String {
    format!("brr-shard-{shard_id}-0.brr-shard-{shard_id}.default.svc.cluster.local")
}

/// Valkey cluster key slot (CRC16/XMODEM of the hash tag, mod 16384),
/// computed independently of the server.
fn key_slot(key: &[u8]) -> u16 {
    let hashed = key
        .iter()
        .position(|&b| b == b'{')
        .and_then(|open| {
            let rest = &key[open + 1..];
            rest.iter()
                .position(|&b| b == b'}')
                .filter(|&close| close > 0)
                .map(|close| &rest[..close])
        })
        .unwrap_or(key);
    crc16::State::<crc16::XMODEM>::calculate(hashed) % 16384
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn cluster_slots() -> anyhow::Result<()> {
    let env = TestEnv::new("cluster_slots").await?;
    let td = env.generate("users", &opts())?;
    env.upload().await?;

    let cluster = env.run_cluster(&TopologySpec::balanced(SHARDS)).await?;
    cluster.wait_for_key(&td.keys[0].key, secs(60)).await?;

    let slots = cluster.shard(0).cluster_slots().await?;
    // Maglev assignment gives each shard one or more non-contiguous ranges,
    // so there are at least as many entries as shards; the exact shard set
    // is checked through the advertised addresses below.
    assert!(slots.len() >= SHARDS, "{slots:?}");
    assert_eq!(covered_slots(&slots).len(), TOTAL_SLOTS);

    let reported: BTreeSet<(String, u16)> = slots.iter().map(|r| r.primary.clone()).collect();
    match env.backend {
        // Each primary is advertised by pod IP; together they cover every
        // shard.
        Backend::K8s => {
            let mut shard_ids = BTreeSet::new();
            for (host, port) in &reported {
                assert!(host.parse::<IpAddr>().is_ok(), "not an IP: {host}");
                assert_eq!(*port, 6379);
                let shard = cluster
                    .shard_for_address(&format!("{host}:{port}"))
                    .await
                    .unwrap_or_else(|| panic!("{host} is not a brr pod IP"));
                shard_ids.insert(shard.shard_id);
            }
            assert_eq!(shard_ids, (0..SHARDS).collect(), "{reported:?}");
        }
        Backend::Bare => {
            let expected: BTreeSet<(String, u16)> = cluster
                .shards
                .iter()
                .map(|s| (s.host.clone(), s.port))
                .collect();
            assert_eq!(reported, expected);
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn cluster_nodes_marks_myself() -> anyhow::Result<()> {
    let env = TestEnv::new("cluster_nodes_marks_myself").await?;
    let td = env.generate("users", &opts())?;
    env.upload().await?;

    let cluster = env.run_cluster(&TopologySpec::balanced(SHARDS)).await?;
    cluster.wait_for_key(&td.keys[0].key, secs(60)).await?;

    for shard in &cluster.shards {
        let text = shard.cluster_nodes().await?;
        let myself: Vec<Vec<&str>> = text
            .lines()
            .map(|line| line.split(' ').collect::<Vec<_>>())
            .filter(|fields| {
                fields
                    .get(2)
                    .is_some_and(|f| f.split(',').any(|flag| flag == "myself"))
            })
            .collect();
        let id = shard.shard_id;
        assert_eq!(myself.len(), 1, "shard {id}: {text}");
        assert_eq!(myself[0][2], "myself,master", "shard {id}: {text}");
        // Valkey's address field: `ip:port@cport[,hostname]`. brr has no
        // cluster bus, so cport is 0.
        let (ip_port, bus_and_hostname) = myself[0][1]
            .split_once('@')
            .unwrap_or_else(|| panic!("shard {id}: no @cport in {text}"));
        let (cport, hostname) = match bus_and_hostname.split_once(',') {
            Some((cport, hostname)) => (cport, Some(hostname)),
            None => (bus_and_hostname, None),
        };
        assert_eq!(cport, "0", "shard {id}: {text}");
        match env.backend {
            Backend::K8s => {
                let (ip, port) = ip_port.rsplit_once(':').unwrap();
                assert!(ip.parse::<IpAddr>().is_ok(), "shard {id}: {text}");
                assert_eq!(port, "6379", "shard {id}: {text}");
                // Its own pod's IP, not a peer's: each shard runs one pod.
                let owner = cluster.shard_for_address(ip_port).await;
                assert_eq!(owner.map(|s| s.shard_id), Some(id), "{text}");
                assert_eq!(
                    hostname,
                    Some(k8s_pod_dns(id).as_str()),
                    "shard {id}: {text}"
                );
            }
            Backend::Bare => {
                assert_eq!(
                    ip_port,
                    format!("{}:{}", shard.host, shard.port),
                    "shard {id}: {text}"
                );
                assert_eq!(hostname, None, "shard {id}: {text}");
            }
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn cluster_keyslot() -> anyhow::Result<()> {
    let env = TestEnv::new("cluster_keyslot").await?;
    let td = env.generate("users", &opts())?;
    env.upload().await?;

    let cluster = env.run_cluster(&TopologySpec::balanced(SHARDS)).await?;
    cluster.wait_for_key(&td.keys[0].key, secs(60)).await?;
    let shard = cluster.shard(0);

    // Known CRC16 values
    assert_eq!(shard.keyslot("foo").await?, 12182);
    assert_eq!(shard.keyslot("bar").await?, 5061);
    assert_eq!(shard.keyslot("hello").await?, 866);

    // Cross-check against an independent CRC16
    for key in ["foo", "bar", "hello"] {
        assert_eq!(
            shard.keyslot(key).await?,
            key_slot(key.as_bytes()),
            "key={key}"
        );
    }

    // Hash tag colocation
    assert_eq!(
        shard.keyslot("{user:123}:profile").await?,
        shard.keyslot("{user:123}:settings").await?
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn moved_redirect() -> anyhow::Result<()> {
    let env = TestEnv::new("moved_redirect").await?;
    let td = env.generate("users", &opts())?;
    env.upload().await?;

    let cluster = env.run_cluster(&TopologySpec::balanced(SHARDS)).await?;
    cluster.wait_for_key(&td.keys[0].key, secs(60)).await?;

    for e in &td.keys {
        if let Err(err) = cluster.shard(0).get(&e.key).await {
            if is_moved(&err) {
                let (addr, slot) = err
                    .redirect_node()
                    .unwrap_or_else(|| panic!("MOVED without a target: {err}"));
                assert!(usize::from(slot) < TOTAL_SLOTS);
                assert!(addr.contains(':'), "MOVED target {addr:?} lacks a port");
                return Ok(());
            }
        }
    }
    panic!("expected at least one MOVED redirect from shard 0");
}
