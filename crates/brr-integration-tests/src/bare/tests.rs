//! End-to-end checks of the bare harness itself.

use std::time::Duration;

use tokio::time::{sleep, Instant};

use super::*;
use crate::ports::try_lease;
use crate::{secs, skip_unless_bare, GenOpts, TestEnv};

/// The ports stay leased while a node is down, when no listener is left to
/// make them look taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn node_keeps_its_ports_across_kill_and_restart() -> anyhow::Result<()> {
    if skip_unless_bare() {
        return Ok(());
    }
    let env = TestEnv::new("node_keeps_its_ports").await?;
    env.generate("users", &GenOpts::default())?;
    env.upload().await?;
    let cluster = env.run_cluster(&TopologySpec::single()).await?;
    let NodeHandle::Bare(process) = &cluster.shard(0).handle else {
        unreachable!("bare backend");
    };
    let ports = [process._ports.resp.port(), process._ports.status.port()];
    assert_eq!(ports[0], cluster.shard(0).port);
    let assert_leased = |when: &str| {
        for port in ports {
            assert!(try_lease(port).unwrap().is_none(), "{port} is free {when}");
        }
    };

    assert_leased("while running");
    cluster.kill_shard(0);
    assert!(!cluster.shard(0).is_alive().await);
    assert_leased("after a kill");
    cluster.restart_shard(0)?;
    cluster.wait_for_shard_alive(0, secs(30)).await?;
    cluster.kill_shard(0);
    assert_leased("after a restart and a kill");
    Ok(())
}

/// A second `brr` on a shard's RESP port starts without an error, so only the
/// identity check can notice it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "integration: run via BRR_IT_BACKEND, see docs/development/testing.md"]
async fn a_second_server_on_a_shards_port_fails_the_health_check() -> anyhow::Result<()> {
    if skip_unless_bare() {
        return Ok(());
    }
    let env = TestEnv::new("second_server_on_port").await?;
    env.generate("users", &GenOpts::default())?;
    env.upload().await?;
    let cluster = env.run_cluster(&TopologySpec::single()).await?;
    let NodeHandle::Bare(process) = &cluster.shard(0).handle else {
        unreachable!("bare backend");
    };

    // The same config with its own status port and data directory.
    let mut leases = lease_ports(2)?.into_iter();
    let ports = NodePorts {
        resp: leases.next().expect("leased two"),
        status: leases.next().expect("leased two"),
    };
    let dir = env.data_dir().with_file_name("intruder");
    std::fs::create_dir_all(dir.join("data"))?;
    let config = std::fs::read_to_string(&process.config_path)?;
    let node_dir = process.config_path.parent().expect("in the node directory");
    let mut intruder_config = config;
    for (from, to) in [
        (
            format!("127.0.0.1:{}", process._ports.status.port()),
            format!("127.0.0.1:{}", ports.status.port()),
        ),
        (node_dir.display().to_string(), dir.display().to_string()),
    ] {
        assert!(
            intruder_config.contains(&from),
            "no {from}: {intruder_config}"
        );
        intruder_config = intruder_config.replace(&from, &to);
    }
    let config_path = dir.join("config.toml");
    std::fs::write(&config_path, intruder_config)?;
    let intruder = BareProcess {
        brr: process.brr.clone(),
        config_path,
        log_path: dir.join("brr.log"),
        env: process.env.clone(),
        child: Mutex::new(None),
        _ports: ports,
    };
    let child = intruder.spawn()?;
    let intruder_pid = rustix::process::Pid::from_child(&child);
    *intruder.child.lock().expect("fresh mutex") = Some(child);

    // Wait for the second server to listen, so that one health check has to
    // notice it: retrying the check would hide it sampling too few connections.
    let listening = format!("listening on 127.0.0.1:{}", cluster.shard(0).port);
    let deadline = Instant::now() + secs(30);
    while !std::fs::read_to_string(&intruder.log_path)?.contains(&listening) {
        assert!(Instant::now() < deadline, "the second server did not start");
        sleep(Duration::from_millis(100)).await;
    }
    let err = cluster
        .wait_for_healthy(secs(10))
        .await
        .expect_err("the second server went unnoticed");
    assert!(
        format!("{err:#}").contains("two servers share the port"),
        "{err:#}"
    );

    // No cluster owns this node, so only its own drop can stop it.
    rustix::process::test_kill_process(intruder_pid)?;
    drop(intruder);
    assert_eq!(
        rustix::process::test_kill_process(intruder_pid),
        Err(rustix::io::Errno::SRCH),
        "the second server outlived its lease"
    );
    Ok(())
}
