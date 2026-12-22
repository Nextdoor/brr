//! Kubernetes backend: kind cluster setup, Helm deployment of the umbrella
//! chart (`tests/integration/chart`), and readiness waits.
//!
//! Each test process locks one of `BRR_IT_K8S_CLUSTERS` kind clusters
//! (default 1) for its whole run, so tests on different clusters run in
//! parallel while tests sharing a cluster serialize.

use std::collections::HashMap;
use std::fs::File;
use std::net::{IpAddr, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

use anyhow::{bail, Context};
use rustix::fs::{flock, FlockOperation};
use serde_json::json;

use crate::cluster::{Cluster, NodeHandle, Shard};
use crate::config::TopologySpec;
use crate::s3::{MINIO_DIGEST, MINIO_IMAGE};
use crate::Backend;

const LABEL_INSTANCE: &str = "app.kubernetes.io/instance=brr";
/// The port every BRR pod serves RESP on, and advertises.
pub(crate) const POD_RESP_PORT: &str = "6379";
const HELM_RELEASE: &str = "brr";
/// Bucket baked into the umbrella chart's `manifestPath`.
pub const BUCKET: &str = "test-bucket";

/// One kind cluster and the host ports mapped into it.
#[derive(Debug, Clone)]
pub struct K8sEnv {
    pub cluster_name: String,
    pub context: String,
    pub base_port: u16,
    pub s3_port: u16,
}

impl K8sEnv {
    fn for_slot(slot: u16) -> Self {
        let cluster_name = format!("brr-integration-{slot}");
        Self {
            context: format!("kind-{cluster_name}"),
            cluster_name,
            base_port: 30379 + slot * 100,
            s3_port: 30566 + slot,
        }
    }

    pub fn s3_endpoint(&self) -> String {
        format!("http://localhost:{}", self.s3_port)
    }
}

/// Exclusive use of one kind cluster for the lifetime of a test process.
pub(crate) struct K8sSlot {
    pub env: K8sEnv,
    _lock: File,
}

pub(crate) fn shard_label(shard_id: usize) -> String {
    format!("{LABEL_INSTANCE},brr.dev/shard={shard_id}")
}

/// Run `kubectl --context <context> <args>`, retrying failures `retries`
/// times with a 1 s backoff.
pub(crate) fn kubectl(context: &str, args: &[&str], retries: u32) -> Output {
    let mut attempt = 0;
    loop {
        let out = Command::new("kubectl")
            .arg("--context")
            .arg(context)
            .args(args)
            .output()
            .expect("kubectl must be installed for the k8s backend");
        if out.status.success() || attempt >= retries {
            return out;
        }
        attempt += 1;
        eprintln!(
            "[k8s] kubectl {args:?} failed (attempt {attempt}/{}): {}",
            retries + 1,
            tail(&String::from_utf8_lossy(&out.stderr), 200)
        );
        std::thread::sleep(Duration::from_secs(1));
    }
}

fn tail(s: &str, n: usize) -> &str {
    let s = s.trim();
    let mut start = s.len().saturating_sub(n);
    while !s.is_char_boundary(start) {
        start += 1;
    }
    &s[start..]
}

/// Run a setup step, logging the command and any failure.
fn run_step(cmd: &mut Command, label: &str, check: bool) -> anyhow::Result<Output> {
    eprintln!("[k8s] {label}: {cmd:?}");
    let out = cmd.output().with_context(|| format!("{label}: spawn"))?;
    if !out.status.success() {
        let msg = format!(
            "[k8s] {label} failed ({})\n  stdout: {}\n  stderr: {}",
            out.status,
            tail(&String::from_utf8_lossy(&out.stdout), 2000),
            tail(&String::from_utf8_lossy(&out.stderr), 2000),
        );
        eprintln!("{msg}");
        if check {
            bail!("{msg}");
        }
    }
    Ok(out)
}

/// True when any pod of `shard_id` has condition Ready=True.
pub(crate) fn any_pod_ready(context: &str, shard_id: usize) -> bool {
    let out = kubectl(
        context,
        &[
            "get",
            "pods",
            "-l",
            &shard_label(shard_id),
            "-o",
            r#"jsonpath={range .items[*]}{.status.conditions[?(@.type=="Ready")].status}{'\n'}{end}"#,
        ],
        1,
    );
    out.status.success()
        && String::from_utf8_lossy(&out.stdout)
            .lines()
            .any(|l| l.trim() == "True")
}

/// Take an exclusive lock on a free cluster slot, waiting for one to free up.
pub(crate) async fn acquire_slot() -> anyhow::Result<K8sSlot> {
    let slots: u16 = std::env::var("BRR_IT_K8S_CLUSTERS")
        .ok()
        .map(|v| v.parse())
        .transpose()
        .context("BRR_IT_K8S_CLUSTERS must be a positive integer")?
        .unwrap_or(1)
        .max(1);
    let deadline = Instant::now() + Duration::from_secs(3600);
    loop {
        for slot in 0..slots {
            let env = K8sEnv::for_slot(slot);
            let file = File::create(lock_path(&format!("{}.lock", env.cluster_name)))?;
            if flock(&file, FlockOperation::NonBlockingLockExclusive).is_ok() {
                return Ok(K8sSlot { env, _lock: file });
            }
        }
        if Instant::now() >= deadline {
            bail!("no kind cluster slot became free within an hour");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

fn lock_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("brr-it-{name}"))
}

/// Create the kind cluster, load images, and install the umbrella chart so
/// MinIO is reachable — unless this cluster was already set up with the
/// current `brr:test` image, in which case this is a no-op.
pub(crate) async fn ensure_cluster(project_root: &Path, env: &K8sEnv) -> anyhow::Result<()> {
    let image_id = docker_image_id("brr:test")
        .context("the k8s backend needs a local brr:test Docker image")?;
    let marker = lock_path(&format!("{}.ready", env.cluster_name));
    let exists = kind_cluster_exists(&env.cluster_name)?;
    if exists && std::fs::read_to_string(&marker).ok().as_deref() == Some(image_id.as_str()) {
        return Ok(());
    }
    // Invalidate first so a setup that fails midway is redone next time.
    match std::fs::remove_file(&marker) {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => return Err(err.into()),
        _ => {}
    }
    let chart_dir = project_root.join("tests/integration/chart");
    let scratch = std::env::temp_dir().join(format!("brr-it-{}-setup", env.cluster_name));
    std::fs::create_dir_all(&scratch)?;

    if !exists {
        let mut ports =
            vec![json!({"containerPort": env.s3_port, "hostPort": env.s3_port, "protocol": "TCP"})];
        for i in 0..MAX_K8S_SHARDS {
            let p = env.base_port + i;
            ports.push(json!({"containerPort": p, "hostPort": p, "protocol": "TCP"}));
        }
        let kind_config = json!({
            "kind": "Cluster",
            "apiVersion": "kind.x-k8s.io/v1alpha4",
            "name": env.cluster_name,
            "nodes": [{"role": "control-plane", "extraPortMappings": ports}],
        });
        // JSON is valid YAML, so kind and Helm read these files directly.
        let config_file = scratch.join("kind-config.yaml");
        std::fs::write(&config_file, kind_config.to_string())?;
        run_step(
            Command::new("kind")
                .args(["create", "cluster", "--name", &env.cluster_name, "--config"])
                .arg(&config_file),
            "kind create cluster",
            true,
        )?;
    }

    run_step(
        Command::new("kind").args([
            "load",
            "docker-image",
            "brr:test",
            "--name",
            &env.cluster_name,
        ]),
        "kind load brr:test",
        true,
    )?;
    // Pre-load MinIO so the in-cluster pod does not pull it.
    let minio = format!("{MINIO_IMAGE}@{MINIO_DIGEST}");
    run_step(
        Command::new("docker").args(["pull", &minio]),
        "docker pull minio",
        false,
    )?;
    run_step(
        Command::new("docker").args(["tag", &minio, "minio:test"]),
        "docker tag minio",
        true,
    )?;
    run_step(
        Command::new("kind").args([
            "load",
            "docker-image",
            "minio:test",
            "--name",
            &env.cluster_name,
        ]),
        "kind load minio",
        true,
    )?;

    {
        // Chart dependencies live in the shared source tree; serialize
        // builds across cluster slots.
        let lock = File::create(lock_path("helm-deps.lock"))?;
        flock(&lock, FlockOperation::LockExclusive)?;
        run_step(
            Command::new("helm").args(["repo", "add", "minio", "https://charts.min.io/"]),
            "helm repo add minio",
            false,
        )?;
        run_step(
            Command::new("helm")
                .arg("dependency")
                .arg("build")
                .arg(&chart_dir),
            "helm dependency build",
            true,
        )?;
    }

    // Initial install (1 shard) brings MinIO up. BRR itself is not waited on:
    // each test uploads its manifests later.
    if let Err(err) = helm_upgrade(&chart_dir, &scratch, &TopologySpec::single(), env) {
        dump_cluster_diagnostics(env);
        return Err(err);
    }
    wait_minio_ready(env).await?;
    std::fs::write(&marker, image_id)?;
    Ok(())
}

fn docker_image_id(image: &str) -> anyhow::Result<String> {
    let out = Command::new("docker")
        .args(["image", "inspect", "-f", "{{.Id}}", image])
        .output()?;
    if !out.status.success() {
        bail!(
            "docker image inspect {image}: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn kind_cluster_exists(name: &str) -> anyhow::Result<bool> {
    let out = Command::new("kind")
        .args(["get", "clusters"])
        .output()
        .context("kind must be installed for the k8s backend")?;
    Ok(String::from_utf8_lossy(&out.stdout)
        .lines()
        .any(|l| l.trim() == name))
}

/// Helm values for a topology; only the dynamic fields, the rest comes from
/// the umbrella chart's `values.yaml`.
/// kind maps this many shard NodePorts to the host (see `ensure_cluster`).
const MAX_K8S_SHARDS: u16 = 3;

fn helm_values(topology: &TopologySpec, env: &K8sEnv) -> serde_json::Value {
    let num_shards = topology.num_shards();
    let (service, shard_node_port) = if num_shards == 1 {
        (
            json!({"enabled": true, "type": "NodePort", "nodePort": env.base_port}),
            json!({"enabled": false}),
        )
    } else {
        (
            json!({"enabled": false, "type": "NodePort"}),
            json!({"enabled": true, "basePort": env.base_port}),
        )
    };
    json!({
        "brr": {
            "shards": num_shards,
            "replicas": 1 + topology.shards[0].num_replicas,
            "service": service,
            "shardNodePort": shard_node_port,
            "config": {"numSlotGroups": topology.num_slot_groups},
        },
        "minio": {"service": {"type": "NodePort", "nodePort": env.s3_port}},
    })
}

fn helm_upgrade(
    chart_dir: &Path,
    scratch: &Path,
    topology: &TopologySpec,
    env: &K8sEnv,
) -> anyhow::Result<()> {
    let values_file = scratch.join("helm-values.yaml");
    std::fs::write(&values_file, helm_values(topology, env).to_string())?;
    run_step(
        Command::new("helm")
            .args(["upgrade", "--install", HELM_RELEASE])
            .arg(chart_dir)
            .arg("-f")
            .arg(&values_file)
            .args(["--kube-context", &env.context, "--timeout=5m"]),
        &format!("helm upgrade ({}-shard)", topology.num_shards()),
        true,
    )?;
    Ok(())
}

/// Redeploy BRR for `topology` (MinIO stays up) and return the cluster once
/// pods, EndpointSlices, and NodePorts are all ready.
pub(crate) fn start_cluster(
    project_root: &Path,
    scratch: &Path,
    topology: &TopologySpec,
    env: &K8sEnv,
) -> anyhow::Result<Cluster> {
    let chart_dir = project_root.join("tests/integration/chart");
    let num_shards = topology.num_shards();
    if num_shards == 0 || num_shards > usize::from(MAX_K8S_SHARDS) {
        bail!("the k8s backend supports 1..={MAX_K8S_SHARDS} shards, got {num_shards}");
    }
    // The chart's `replicas` applies to every shard's StatefulSet.
    if topology
        .shards
        .iter()
        .any(|s| s.num_replicas != topology.shards[0].num_replicas)
    {
        bail!("the k8s backend needs the same replica count on every shard");
    }

    // Remove the previous test's BRR resources so the StatefulSets are
    // recreated for this topology.
    delete_brr_resources(env);
    wait_brr_pods_gone(env);

    if let Err(err) = helm_upgrade(&chart_dir, scratch, topology, env) {
        dump_cluster_diagnostics(env);
        return Err(err);
    }

    let total_pods: usize = topology.shards.iter().map(|s| 1 + s.num_replicas).sum();
    wait_pods_ready(total_pods, env)?;
    // Pod readiness != EndpointSlice readiness: the controller lags. The
    // server's topology watcher builds its initial view from EndpointSlices,
    // so let them converge before tests start routing.
    wait_endpoints_ready(total_pods, num_shards, env);
    // kube-proxy installs NodePort rules on its own cadence; on a 1 -> N
    // shard upgrade the new NodePorts can lag EndpointSlice readiness by
    // seconds, and an unrouted NodePort looks like a missing key.
    wait_nodeports_routable(num_shards, env)?;

    let shards = (0..num_shards)
        .map(|i| Shard {
            shard_id: i,
            host: "127.0.0.1".to_string(),
            port: env.base_port + u16::try_from(i).expect("few shards"),
            handle: NodeHandle::K8s {
                context: env.context.clone(),
            },
        })
        .collect();
    let mut cluster = Cluster::new(
        Backend::K8s,
        topology.clone(),
        shards,
        (0..num_shards).map(|_| Vec::new()).collect(),
        Some(env.clone()),
    );
    // Advertised addresses, so MOVED and CLUSTER SLOTS resolve to NodePorts.
    // brr advertises pod IPs by default, which `Cluster::shard_for_address`
    // resolves through `pod_shards`; the DNS names below cover the
    // `hostname` endpoint type ("{pod}.{service}.{namespace}.svc.{domain}").
    for (i, spec) in topology.shards.iter().enumerate() {
        cluster.alias(format!("brr-shard-{i}:6379"), i);
        for ordinal in 0..=spec.num_replicas {
            cluster.alias(
                format!("brr-shard-{i}-{ordinal}.brr-shard-{i}.default.svc.cluster.local:6379"),
                i,
            );
        }
    }
    Ok(cluster)
}

/// Every BRR pod's IP and shard index, the latter from its `brr.dev/shard`
/// label. `None` if the pods could not be listed, with the reason printed.
/// Runs kubectl, so it blocks, for at most about 11 s.
pub(crate) fn pod_shards(env: &K8sEnv) -> Option<HashMap<IpAddr, usize>> {
    let out = kubectl(
        &env.context,
        &[
            "get",
            "pods",
            "-l",
            LABEL_INSTANCE,
            "-o",
            r#"jsonpath={range .items[*]}{.status.podIP} {.metadata.labels.brr\.dev/shard}{'\n'}{end}"#,
            "--request-timeout=5s",
        ],
        1,
    );
    if !out.status.success() {
        eprintln!(
            "[k8s] could not list pods: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
        return None;
    }
    let pods = String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|line| {
            // A pod that is not scheduled yet has no IP.
            let (ip, shard) = line.split_once(' ')?;
            Some((ip.parse().ok()?, shard.trim().parse().ok()?))
        })
        .collect();
    Some(pods)
}

fn brr_pod_lines(env: &K8sEnv) -> usize {
    let out = kubectl(
        &env.context,
        &["get", "pods", "-l", LABEL_INSTANCE, "--no-headers"],
        0,
    );
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|l| !l.trim().is_empty())
        .count()
}

fn wait_pods_ready(expected: usize, env: &K8sEnv) -> anyhow::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(180);
    while brr_pod_lines(env) < expected {
        if Instant::now() >= deadline {
            dump_cluster_diagnostics(env);
            bail!("expected {expected} BRR pods, timed out waiting");
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let out = kubectl(
            &env.context,
            &[
                "wait",
                "--for=condition=ready",
                "pod",
                "-l",
                LABEL_INSTANCE,
                "--timeout=2s",
                "--all",
            ],
            0,
        );
        if out.status.success() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            dump_cluster_diagnostics(env);
            bail!("BRR pods did not become ready within 180s");
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

fn wait_endpoints_ready(expected: usize, num_shards: usize, env: &K8sEnv) {
    let services: Vec<String> = (0..num_shards).map(|i| format!("brr-shard-{i}")).collect();
    let selector = format!("kubernetes.io/service-name in ({})", services.join(","));
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut ready = 0;
    while Instant::now() < deadline {
        let out = kubectl(
            &env.context,
            &[
                "get",
                "endpointslices",
                "-l",
                &selector,
                "-o",
                r"jsonpath={range .items[*]}{range .endpoints[*]}{.conditions.ready}{'\n'}{end}{end}",
            ],
            0,
        );
        ready = String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter(|l| l.trim() == "true")
            .count();
        if ready >= expected {
            return;
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    eprintln!(
        "[k8s] EndpointSlice readiness did not converge within 60s \
         (expected {expected} ready, got {ready}); proceeding anyway"
    );
}

fn wait_nodeports_routable(num_shards: usize, env: &K8sEnv) -> anyhow::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut pending: Vec<u16> = (0..num_shards)
        .map(|i| env.base_port + u16::try_from(i).expect("few shards"))
        .collect();
    while !pending.is_empty() && Instant::now() < deadline {
        pending.retain(|&port| {
            let addr = SocketAddr::from(([127, 0, 0, 1], port));
            TcpStream::connect_timeout(&addr, Duration::from_millis(500)).is_err()
        });
        if !pending.is_empty() {
            std::thread::sleep(Duration::from_millis(250));
        }
    }
    if !pending.is_empty() {
        dump_cluster_diagnostics(env);
        bail!("NodePorts did not become routable within 60s: {pending:?}");
    }
    Ok(())
}

async fn wait_minio_ready(env: &K8sEnv) -> anyhow::Result<()> {
    let url = format!("{}/minio/health/ready", env.s3_endpoint());
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()?;
    let deadline = Instant::now() + Duration::from_secs(180);
    while Instant::now() < deadline {
        if client
            .get(&url)
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    dump_cluster_diagnostics(env);
    bail!("MinIO did not become ready within 180s: {url}")
}

/// Delete BRR StatefulSets, Services, ConfigMaps, PDBs, and pods; MinIO
/// uses a different label and is left running.
pub(crate) fn delete_brr_resources(env: &K8sEnv) {
    for kind in ["statefulsets", "services", "configmaps", "pdb"] {
        kubectl(
            &env.context,
            &["delete", kind, "-l", LABEL_INSTANCE, "--ignore-not-found"],
            0,
        );
    }
    force_delete_pods(env);
}

fn force_delete_pods(env: &K8sEnv) {
    kubectl(
        &env.context,
        &[
            "delete",
            "pods",
            "-l",
            LABEL_INSTANCE,
            "--force",
            "--grace-period=0",
            "--ignore-not-found",
        ],
        0,
    );
}

fn wait_brr_pods_gone(env: &K8sEnv) {
    let wait = |secs| {
        let deadline = Instant::now() + Duration::from_secs(secs);
        while Instant::now() < deadline {
            if brr_pod_lines(env) == 0 {
                return true;
            }
            std::thread::sleep(Duration::from_millis(500));
        }
        false
    };
    if wait(60) {
        return;
    }
    force_delete_pods(env);
    if !wait(15) {
        eprintln!("[k8s] BRR pods still present after force delete");
    }
}

/// Print pods, BRR pod descriptions, events, and per-pod logs.
pub(crate) fn dump_cluster_diagnostics(env: &K8sEnv) {
    let ctx = env.context.as_str();
    let sections: [(&str, Vec<&str>); 3] = [
        ("All pods", vec!["get", "pods", "-A", "-o", "wide"]),
        (
            "Pod describe (brr)",
            vec!["describe", "pods", "-l", LABEL_INSTANCE],
        ),
        (
            "Events (sorted by time)",
            vec!["get", "events", "--sort-by=.lastTimestamp", "-A"],
        ),
    ];
    for (title, args) in sections {
        let out = kubectl(ctx, &args, 0);
        eprintln!(
            "[k8s] === {title} ===\n{}",
            tail(&String::from_utf8_lossy(&out.stdout), 4000)
        );
    }
    let pods = kubectl(
        ctx,
        &[
            "get",
            "pods",
            "-l",
            LABEL_INSTANCE,
            "--no-headers",
            "-o",
            "custom-columns=NAME:.metadata.name",
        ],
        0,
    );
    for pod in String::from_utf8_lossy(&pods.stdout)
        .lines()
        .map(str::trim)
        .filter(|p| !p.is_empty())
    {
        let logs = kubectl(ctx, &["logs", pod, "--tail=100", "--all-containers"], 0);
        eprintln!(
            "[k8s] === Logs: {pod} ===\n{}",
            tail(&String::from_utf8_lossy(&logs.stdout), 3000)
        );
    }
}
