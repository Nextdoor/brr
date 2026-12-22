//! Shards, clusters, MOVED-following reads, and polling helpers.

use std::collections::{BTreeSet, HashMap};
use std::net::IpAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{anyhow, bail, Context};
use redis::aio::MultiplexedConnection;
use redis::{
    AsyncConnectionConfig, ErrorKind, FromRedisValue, RedisError, RedisResult, Value,
    VerbatimFormat,
};
use serde::Deserialize;
use tokio::time::{sleep, Instant};

use crate::bare::NodePorts;
use crate::config::TopologySpec;
use crate::data::Entry;
use crate::k8s::{self, kubectl, K8sEnv};
use crate::{Backend, Protocol};

/// Per-request connect and response timeout, matching what an impatient
/// client would use; a dead shard must fail fast rather than stall polling.
const CLIENT_TIMEOUT: Duration = Duration::from_secs(1);
/// Connections sampled per shard primary to check that only its own process
/// answers. The kernel spreads connections over every listener on a port, so
/// with two identically configured processes each sample has an even chance of
/// reaching the wrong one.
const IDENTITY_SAMPLES: usize = 32;
const POLL: Duration = Duration::from_millis(500);
pub const TOTAL_SLOTS: usize = 16384;

/// True for errors the server sent (`MOVED`, `CLUSTERDOWN`, `ERR`, ...), as
/// opposed to connection-level failures.
pub fn is_server_error(err: &RedisError) -> bool {
    matches!(err.kind(), ErrorKind::Server(_) | ErrorKind::Extension)
}

pub fn is_moved(err: &RedisError) -> bool {
    matches!(err.kind(), ErrorKind::Server(redis::ServerErrorKind::Moved))
}

/// How a node is run, and therefore how it is killed and inspected.
pub(crate) enum NodeHandle {
    Bare(BareProcess),
    K8s { context: String },
}

pub(crate) struct BareProcess {
    pub brr: PathBuf,
    pub config_path: PathBuf,
    pub log_path: PathBuf,
    pub env: Vec<(String, String)>,
    pub child: Mutex<Option<Child>>,
    /// Held across kills and restarts, until the cluster has stopped the node.
    pub _ports: NodePorts,
}

impl BareProcess {
    pub fn spawn(&self) -> anyhow::Result<Child> {
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log_path)?;
        Command::new(&self.brr)
            .arg(&self.config_path)
            .env_clear()
            .envs(self.env.iter().map(|(k, v)| (k, v)))
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log)
            .spawn()
            .with_context(|| format!("spawn {}", self.brr.display()))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Child>> {
        self.child
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// SIGKILL and reap. The handle is dropped so a later stop never signals
    /// a recycled PID.
    fn kill(&self) {
        if let Some(mut child) = self.lock().take() {
            reap(&mut child);
        }
    }

    /// SIGTERM, then SIGKILL if the process has not exited within 2 s.
    fn stop(&self) {
        let Some(mut child) = self.lock().take() else {
            return;
        };
        // The child is unreaped, so its PID cannot have been reused; ESRCH
        // just means it already exited, which the wait below handles.
        if let Err(err) = rustix::process::kill_process(
            rustix::process::Pid::from_child(&child),
            rustix::process::Signal::TERM,
        ) {
            eprintln!("SIGTERM brr pid {}: {err}", child.id());
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while std::time::Instant::now() < deadline {
            if matches!(child.try_wait(), Ok(Some(_))) {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        reap(&mut child);
    }
}

/// Runs before `_ports` is dropped, so the ports stay leased until the process
/// has exited, even when cluster startup fails partway.
impl Drop for BareProcess {
    fn drop(&mut self) {
        self.stop();
    }
}

fn reap(child: &mut Child) {
    if let Err(err) = child.kill() {
        eprintln!("kill brr pid {}: {err}", child.id());
    }
    if let Err(err) = child.wait() {
        eprintln!("wait for brr pid {}: {err}", child.id());
    }
}

/// A single BRR node: a subprocess (bare) or a StatefulSet's pods reached via
/// a NodePort (k8s).
pub struct Shard {
    pub shard_id: usize,
    pub host: String,
    pub port: u16,
    pub(crate) handle: NodeHandle,
}

impl Shard {
    /// A new connection to this shard that negotiates `protocol` (a RESP3
    /// connection sends `HELLO 3` before anything else).
    pub async fn connection(&self, protocol: Protocol) -> RedisResult<MultiplexedConnection> {
        let client = redis::Client::open(format!(
            "redis://{}:{}/?protocol={}",
            self.host,
            self.port,
            protocol.url_param()
        ))?;
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(CLIENT_TIMEOUT))
            .set_response_timeout(Some(CLIENT_TIMEOUT));
        client
            .get_multiplexed_async_connection_with_config(&config)
            .await
    }

    /// Run one command on a fresh connection to this shard, on the suite's
    /// protocol ([`Protocol::from_env`]).
    pub async fn query<T: FromRedisValue>(&self, cmd: &redis::Cmd) -> RedisResult<T> {
        self.query_on(Protocol::from_env(), cmd).await
    }

    /// Run one command on a fresh connection that negotiates `protocol`.
    pub async fn query_on<T: FromRedisValue>(
        &self,
        protocol: Protocol,
        cmd: &redis::Cmd,
    ) -> RedisResult<T> {
        let mut conn = self.connection(protocol).await?;
        cmd.query_async(&mut conn).await
    }

    /// The text of a reply Valkey sends with `addReplyVerbatim` (INFO,
    /// CLUSTER INFO, CLUSTER NODES), checking it arrived in the suite
    /// protocol's shape; see [`text_reply`].
    async fn text_query(&self, cmd: &redis::Cmd) -> anyhow::Result<String> {
        let protocol = Protocol::from_env();
        text_reply(protocol, self.query_on(protocol, cmd).await?)
    }

    pub async fn get(&self, key: &str) -> RedisResult<Option<Vec<u8>>> {
        self.query(redis::cmd("GET").arg(key)).await
    }

    pub async fn ping(&self) -> RedisResult<String> {
        self.query(&redis::cmd("PING")).await
    }

    pub async fn is_alive(&self) -> bool {
        self.ping().await.is_ok()
    }

    pub async fn cluster_info(&self) -> anyhow::Result<String> {
        self.text_query(redis::cmd("CLUSTER").arg("INFO")).await
    }

    pub async fn cluster_nodes(&self) -> anyhow::Result<String> {
        self.text_query(redis::cmd("CLUSTER").arg("NODES")).await
    }

    pub async fn cluster_slots(&self) -> anyhow::Result<Vec<SlotRange>> {
        let raw: Value = self.query(redis::cmd("CLUSTER").arg("SLOTS")).await?;
        parse_cluster_slots(&raw)
    }

    pub async fn keyslot(&self, key: &str) -> RedisResult<u16> {
        self.query(redis::cmd("CLUSTER").arg("KEYSLOT").arg(key))
            .await
    }

    /// `BRR STATUS`; reads coordinator metadata only, so it does not count
    /// as a query against any keyspace.
    pub async fn status(&self) -> Option<ShardStatus> {
        let raw = self.status_json().await?;
        serde_json::from_str(&raw).ok()
    }

    async fn status_json(&self) -> Option<String> {
        self.query(redis::cmd("BRR").arg("STATUS")).await.ok()
    }

    /// True when `CLUSTER INFO` reports `cluster_state:ok`, i.e. every shard
    /// has an online primary (not merely that this node answers PING).
    /// Panics on a [`WrongReplyType`], which waiting cannot fix.
    pub async fn cluster_state_ok(&self) -> bool {
        match self.cluster_info().await {
            Ok(info) => info_field(&info, "cluster_state") == Some("ok"),
            // A wrong reply type is a bug, not a transient state, so it must
            // fail the wait now instead of becoming a timeout.
            Err(err) if err.is::<WrongReplyType>() => panic!("{err}"),
            Err(_) => false,
        }
    }

    /// Readiness of the pods backing this shard (k8s), or PING (bare).
    ///
    /// Pod conditions are authoritative in k8s: a NodePort PING can still be
    /// routed to a just-deleted pod, or to its replacement before kube-proxy
    /// catches up.
    pub async fn is_pod_ready(&self) -> bool {
        match &self.handle {
            NodeHandle::Bare(_) => self.is_alive().await,
            NodeHandle::K8s { context } => k8s::any_pod_ready(context, self.shard_id),
        }
    }

    /// PING, falling back to pod readiness in k8s so restart detection does
    /// not hinge on NodePort convergence.
    pub async fn is_ready(&self) -> bool {
        if self.is_alive().await {
            return true;
        }
        match &self.handle {
            NodeHandle::Bare(_) => false,
            NodeHandle::K8s { context } => k8s::any_pod_ready(context, self.shard_id),
        }
    }

    /// SIGKILL the process (bare) or force-delete the shard's pods (k8s).
    pub fn kill(&self) {
        match &self.handle {
            NodeHandle::Bare(p) => p.kill(),
            NodeHandle::K8s { context } => {
                kubectl(
                    context,
                    &[
                        "delete",
                        "pod",
                        "-l",
                        &k8s::shard_label(self.shard_id),
                        "--force",
                        "--grace-period=0",
                    ],
                    0,
                );
            }
        }
    }

    /// Restart a killed bare process (re-ingesting from S3). In k8s the
    /// StatefulSet recreates deleted pods, so this deletes them.
    pub fn restart(&self) -> anyhow::Result<()> {
        match &self.handle {
            NodeHandle::Bare(p) => {
                p.kill();
                let child = p.spawn()?;
                *p.lock() = Some(child);
                Ok(())
            }
            NodeHandle::K8s { .. } => {
                self.kill();
                Ok(())
            }
        }
    }

    /// Force-delete one pod (by StatefulSet ordinal) of this shard.
    pub fn kill_pod(&self, ordinal: usize) -> anyhow::Result<()> {
        let context = self.k8s_context()?;
        kubectl(
            context,
            &[
                "delete",
                "pod",
                &format!("brr-shard-{}-{ordinal}", self.shard_id),
                "--force",
                "--grace-period=0",
            ],
            0,
        );
        Ok(())
    }

    /// Patch the shard's StatefulSet so pods recreated from now on never
    /// become Ready: switch to `OnDelete` (existing pods are untouched) and
    /// replace the readiness probe with a TCP check of port 1, which nothing
    /// listens on. An exec probe would need a binary, and the server image
    /// is distroless.
    pub fn disable_readiness(&self) -> anyhow::Result<()> {
        let context = self.k8s_context()?;
        let patch = serde_json::json!([
            {"op": "replace", "path": "/spec/updateStrategy", "value": {"type": "OnDelete"}},
            {"op": "replace", "path": "/spec/template/spec/containers/0/readinessProbe",
             "value": {"tcpSocket": {"port": 1}}},
        ]);
        let out = kubectl(
            context,
            &[
                "patch",
                "statefulset",
                &format!("brr-shard-{}", self.shard_id),
                "--type=json",
                "-p",
                &patch.to_string(),
            ],
            0,
        );
        if !out.status.success() {
            bail!(
                "disable readiness on shard {}: {}",
                self.shard_id,
                String::from_utf8_lossy(&out.stderr)
            );
        }
        Ok(())
    }

    fn k8s_context(&self) -> anyhow::Result<&str> {
        match &self.handle {
            NodeHandle::K8s { context } => Ok(context),
            NodeHandle::Bare(_) => Err(anyhow!("operation requires the k8s backend")),
        }
    }

    /// Recent server log output.
    pub fn logs(&self) -> String {
        match &self.handle {
            NodeHandle::Bare(p) => std::fs::read_to_string(&p.log_path).unwrap_or_default(),
            NodeHandle::K8s { context } => {
                let out = kubectl(
                    context,
                    &[
                        "logs",
                        "-l",
                        &k8s::shard_label(self.shard_id),
                        "--tail=50",
                        "--all-containers=true",
                    ],
                    0,
                );
                String::from_utf8_lossy(&out.stdout).into_owned()
            }
        }
    }

    /// Check that connections to this shard's port only reach the process the
    /// harness started for it (bare; no-op on k8s). brr binds with
    /// `SO_REUSEPORT`, so another process on the port would silently answer
    /// some of them.
    ///
    /// Retries connection errors forever, so callers must set a timeout.
    async fn check_identity(&self) -> anyhow::Result<()> {
        let NodeHandle::Bare(process) = &self.handle else {
            return Ok(());
        };
        let pid = process
            .lock()
            .as_ref()
            .map(Child::id)
            .ok_or_else(|| anyhow!("shard {} is not running", self.shard_id))?;
        for _ in 0..IDENTITY_SAMPLES {
            let info = loop {
                match self.text_query(redis::cmd("INFO").arg("server")).await {
                    // An error the server sent is an answer, so it fails below.
                    Err(err)
                        if err
                            .downcast_ref::<RedisError>()
                            .is_some_and(|err| !is_server_error(err)) =>
                    {
                        eprintln!("identity check of shard {}: {err}; retrying", self.shard_id);
                        sleep(POLL).await;
                    }
                    result => break result,
                }
            };
            info.and_then(|info| check_process_id(&info, pid))
                .with_context(|| format!("shard {} on port {}", self.shard_id, self.port))?;
        }
        Ok(())
    }

    fn stop(&self) {
        if let NodeHandle::Bare(p) = &self.handle {
            p.stop();
        }
    }
}

/// A text reply of the wrong RESP type for its protocol: always a bug, never
/// a transient failure, so polling loops stop on it.
#[derive(Debug)]
pub struct WrongReplyType(String);

impl std::fmt::Display for WrongReplyType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for WrongReplyType {}

/// The text of a reply Valkey sends with `addReplyVerbatim` (INFO, CLUSTER
/// INFO, CLUSTER NODES): a `txt` verbatim string on RESP3 and a bulk string on
/// RESP2. Any other shape is an error, rather than being converted the way
/// `String: FromRedisValue` would accept either.
pub fn text_reply(protocol: Protocol, reply: Value) -> anyhow::Result<String> {
    match (protocol, reply) {
        (
            Protocol::Resp3,
            Value::VerbatimString {
                format: VerbatimFormat::Text,
                text,
            },
        ) => Ok(text),
        (Protocol::Resp2, Value::BulkString(bytes)) => String::from_utf8(bytes)
            .map_err(|err| WrongReplyType(format!("text reply is not UTF-8: {err}")).into()),
        (protocol, other) => Err(WrongReplyType(format!(
            "expected {} for a text reply on {protocol:?}, got {other:?}",
            match protocol {
                Protocol::Resp2 => "a bulk string",
                Protocol::Resp3 => "a txt verbatim string",
            }
        ))
        .into()),
    }
}

/// Value of `field` in `CLUSTER INFO` output.
pub fn info_field<'a>(info: &'a str, field: &str) -> Option<&'a str> {
    info.lines().find_map(|line| {
        line.strip_prefix(field)
            .and_then(|rest| rest.strip_prefix(':'))
            .map(str::trim)
    })
}

/// Check that `INFO server` output came from process `pid`.
fn check_process_id(info: &str, pid: u32) -> anyhow::Result<()> {
    match info_field(info, "process_id") {
        Some(answered) if answered == pid.to_string() => Ok(()),
        Some(answered) => bail!(
            "process {answered} answered instead of this cluster's process {pid}: \
             two servers share the port"
        ),
        None => bail!("INFO server has no process_id: {info:?}"),
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ShardStatus {
    pub status: String,
    pub keyspaces: Vec<KeyspaceStatus>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct KeyspaceStatus {
    pub name: String,
    pub status: String,
}

/// A `host:port` node address.
pub type Addr = (String, u16);

/// One `CLUSTER SLOTS` entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotRange {
    pub start: u16,
    pub end: u16,
    pub primary: Addr,
    pub replicas: Vec<Addr>,
}

fn parse_cluster_slots(raw: &Value) -> anyhow::Result<Vec<SlotRange>> {
    let Value::Array(entries) = raw else {
        bail!("CLUSTER SLOTS: expected array, got {raw:?}");
    };
    entries
        .iter()
        .map(|entry| {
            let Value::Array(fields) = entry else {
                bail!("CLUSTER SLOTS entry: expected array, got {entry:?}");
            };
            if fields.len() < 3 {
                bail!("CLUSTER SLOTS entry needs start, end, and a node: {fields:?}");
            }
            let start: u16 = redis::from_redis_value_ref(&fields[0])?;
            let end: u16 = redis::from_redis_value_ref(&fields[1])?;
            let nodes = fields[2..]
                .iter()
                .map(parse_node)
                .collect::<anyhow::Result<Vec<_>>>()?;
            let mut nodes = nodes.into_iter();
            let primary = nodes.next().expect("len checked above");
            Ok(SlotRange {
                start,
                end,
                primary,
                replicas: nodes.collect(),
            })
        })
        .collect()
}

fn parse_node(node: &Value) -> anyhow::Result<Addr> {
    let Value::Array(parts) = node else {
        bail!("CLUSTER SLOTS node: expected array, got {node:?}");
    };
    if parts.len() < 2 {
        bail!("CLUSTER SLOTS node needs host and port: {parts:?}");
    }
    let host: String = redis::from_redis_value_ref(&parts[0])?;
    let port: u16 = redis::from_redis_value_ref(&parts[1])?;
    Ok((host, port))
}

/// The pod IP in an advertised `ip:port`, if the port is the one pods serve
/// RESP on. The harness connects through NodePorts, so a wrong port has to be
/// rejected here: no connection would fail on it.
fn pod_ip(addr: &str) -> Option<IpAddr> {
    let (ip, port) = addr.rsplit_once(':')?;
    (port == k8s::POD_RESP_PORT).then(|| ip.parse().ok())?
}

/// Set of slots covered by a `CLUSTER SLOTS` response.
pub fn covered_slots(ranges: &[SlotRange]) -> BTreeSet<u16> {
    ranges.iter().flat_map(|r| r.start..=r.end).collect()
}

/// Number of distinct shards in a `CLUSTER SLOTS` response.
///
/// Maglev ownership is non-contiguous, so one shard appears as several ranges
/// advertising the same primary; count primaries, not ranges.
pub fn distinct_primaries(ranges: &[SlotRange]) -> usize {
    ranges
        .iter()
        .map(|r| &r.primary)
        .collect::<BTreeSet<_>>()
        .len()
}

/// A running BRR cluster. Stops its nodes when dropped.
pub struct Cluster {
    pub backend: Backend,
    pub topology: TopologySpec,
    pub shards: Vec<Shard>,
    pub replicas: Vec<Vec<Shard>>,
    /// Advertised `host:port` -> (shard id, replica index or `None` for the
    /// primary). Resolves MOVED targets and CLUSTER SLOTS primaries.
    node_map: HashMap<String, (usize, Option<usize>)>,
    /// Pod IP -> shard id (k8s), as last listed. Reloaded when an advertised
    /// IP is not in it, since a recreated pod gets a new IP.
    pod_shards: tokio::sync::Mutex<HashMap<IpAddr, usize>>,
    k8s: Option<K8sEnv>,
}

impl Cluster {
    pub(crate) fn new(
        backend: Backend,
        topology: TopologySpec,
        shards: Vec<Shard>,
        replicas: Vec<Vec<Shard>>,
        k8s: Option<K8sEnv>,
    ) -> Self {
        let mut node_map = HashMap::new();
        for s in &shards {
            node_map.insert(format!("{}:{}", s.host, s.port), (s.shard_id, None));
        }
        for (shard_id, list) in replicas.iter().enumerate() {
            for (i, r) in list.iter().enumerate() {
                node_map.insert(format!("{}:{}", r.host, r.port), (shard_id, Some(i)));
            }
        }
        Self {
            backend,
            topology,
            shards,
            replicas,
            node_map,
            pod_shards: tokio::sync::Mutex::default(),
            k8s,
        }
    }

    /// Register an extra advertised address (e.g. a k8s pod FQDN) for a shard.
    pub(crate) fn alias(&mut self, addr: String, shard_id: usize) {
        self.node_map.insert(addr, (shard_id, None));
    }

    pub fn shard(&self, shard_id: usize) -> &Shard {
        &self.shards[shard_id]
    }

    /// Resolve an advertised `host:port` to the node serving it.
    ///
    /// In k8s, an address not registered up front is taken to be a pod IP
    /// (brr's default advertised endpoint) and resolved to that pod's shard.
    pub async fn shard_for_address(&self, addr: &str) -> Option<&Shard> {
        if let Some(&(shard_id, replica)) = self.node_map.get(addr) {
            return Some(match replica {
                None => &self.shards[shard_id],
                Some(i) => &self.replicas[shard_id][i],
            });
        }
        let env = self.k8s.as_ref()?;
        let ip = pod_ip(addr)?;
        let mut pod_shards = self.pod_shards.lock().await;
        if !pod_shards.contains_key(&ip) {
            let env = env.clone();
            // kubectl blocks, so keep it off the runtime's workers.
            *pod_shards = tokio::task::spawn_blocking(move || k8s::pod_shards(&env))
                .await
                .expect("listing pods panicked")?;
        }
        self.shards.get(*pod_shards.get(&ip)?)
    }

    /// Run a single-key command against the cluster, following MOVED.
    ///
    /// Tries each shard in order. A server error (e.g. CLUSTERDOWN) from one
    /// shard does not stop iteration — another shard may own the slot and
    /// serve it directly. If no shard answers successfully, the last server
    /// error is returned, or the last connection error when every shard was
    /// unreachable. A MOVED to an unknown address yields `Ok(None)`.
    async fn routed<T: FromRedisValue>(&self, cmd: &redis::Cmd) -> RedisResult<Option<T>> {
        let mut last_server_error = None;
        let mut last_conn_error = None;
        for shard in &self.shards {
            let err = match shard.query(cmd).await {
                Ok(v) => return Ok(Some(v)),
                Err(err) if is_moved(&err) => {
                    let Some((addr, _)) = err.redirect_node() else {
                        return Ok(None);
                    };
                    let Some(target) = self.shard_for_address(addr).await else {
                        return Ok(None);
                    };
                    match target.query(cmd).await {
                        Ok(v) => return Ok(Some(v)),
                        Err(err) => err,
                    }
                }
                Err(err) => err,
            };
            if is_server_error(&err) {
                last_server_error = Some(err);
            } else {
                last_conn_error = Some(err);
            }
        }
        // Every shard failed; never report that as a missing key.
        Err(last_server_error
            .or(last_conn_error)
            .expect("a cluster has at least one shard"))
    }

    /// GET through the cluster. `Ok(None)` for a missing key.
    pub async fn get(&self, key: &str) -> RedisResult<Option<Vec<u8>>> {
        Ok(self.routed(redis::cmd("GET").arg(key)).await?.flatten())
    }

    pub async fn exists(&self, key: &str) -> RedisResult<bool> {
        Ok(self
            .routed::<i64>(redis::cmd("EXISTS").arg(key))
            .await?
            .is_some_and(|n| n > 0))
    }

    pub async fn wait_for_key(&self, key: &str, timeout: Duration) -> anyhow::Result<()> {
        let deadline = Instant::now() + timeout;
        let mut last_error = None;
        while Instant::now() < deadline {
            match self.get(key).await {
                Ok(Some(_)) => return Ok(()),
                Ok(None) => last_error = None,
                Err(err) => last_error = Some(err.to_string()),
            }
            sleep(POLL).await;
        }
        Err(self
            .diag(&format!(
                "key {key:?} did not appear within {timeout:?} (last_error={last_error:?})"
            ))
            .await)
    }

    pub async fn wait_for_value(
        &self,
        key: &str,
        expected: &[u8],
        timeout: Duration,
    ) -> anyhow::Result<()> {
        let deadline = Instant::now() + timeout;
        let mut last_actual = None;
        let mut last_error = None;
        while Instant::now() < deadline {
            match self.get(key).await {
                Ok(v) => {
                    last_error = None;
                    if v.as_deref() == Some(expected) {
                        return Ok(());
                    }
                    last_actual = v;
                }
                Err(err) => last_error = Some(err.to_string()),
            }
            sleep(POLL).await;
        }
        Err(self
            .diag(&format!(
                "key {key:?} did not reach expected value within {timeout:?} \
                 (last_actual={last_actual:?}, last_error={last_error:?})"
            ))
            .await)
    }

    /// Wait until one shard is reachable again.
    ///
    /// Weaker than [`Self::wait_for_healthy`]: after a k8s pod is recreated
    /// the other shards may still report `cluster_state:fail` until their
    /// topology watchers converge, even though this shard works. Follow up
    /// with [`Self::wait_for_key`] for key-level readiness.
    pub async fn wait_for_shard_alive(
        &self,
        shard_id: usize,
        timeout: Duration,
    ) -> anyhow::Result<()> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if self.shards[shard_id].is_ready().await {
                return Ok(());
            }
            sleep(POLL).await;
        }
        Err(self
            .diag(&format!(
                "shard {shard_id} did not become alive within {timeout:?}"
            ))
            .await)
    }

    /// Wait until a shard stops serving: no Ready pods (k8s) or no PING
    /// response (bare). NodePort PING is not used in k8s because the
    /// StatefulSet's replacement pod can answer before kube-proxy drops the
    /// old endpoint.
    pub async fn wait_for_shard_dead(
        &self,
        shard_id: usize,
        timeout: Duration,
    ) -> anyhow::Result<()> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if !self.shards[shard_id].is_pod_ready().await {
                return Ok(());
            }
            sleep(POLL).await;
        }
        Err(self
            .diag(&format!("shard {shard_id} did not die within {timeout:?}"))
            .await)
    }

    /// Wait until no shard has `keyspace` loaded, per `BRR STATUS`.
    pub async fn wait_for_keyspace_removed(
        &self,
        keyspace: &str,
        timeout: Duration,
    ) -> anyhow::Result<()> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let mut present = false;
            for shard in &self.shards {
                match shard.status().await {
                    Some(s) if !s.keyspaces.iter().any(|k| k.name == keyspace) => {}
                    _ => {
                        present = true;
                        break;
                    }
                }
            }
            if !present {
                return Ok(());
            }
            sleep(POLL).await;
        }
        Err(self
            .diag(&format!(
                "keyspace {keyspace:?} was not removed within {timeout:?}"
            ))
            .await)
    }

    /// Wait until every shard reports `keyspace` with status `ready`, per
    /// `BRR STATUS`.
    pub async fn wait_for_keyspace_ready(
        &self,
        keyspace: &str,
        timeout: Duration,
    ) -> anyhow::Result<()> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let mut all_ready = true;
            for shard in &self.shards {
                let ready = shard.status().await.is_some_and(|s| {
                    s.keyspaces
                        .iter()
                        .any(|k| k.name == keyspace && k.status == "ready")
                });
                if !ready {
                    all_ready = false;
                    break;
                }
            }
            if all_ready {
                return Ok(());
            }
            sleep(POLL).await;
        }
        Err(self
            .diag(&format!(
                "keyspace {keyspace:?} was not ready within {timeout:?}"
            ))
            .await)
    }

    /// Wait until every shard answers PING and reports `cluster_state:ok`.
    ///
    /// PING alone is not enough: a k8s pod can accept connections before its
    /// EndpointSlice is Ready, leaving the topology with a failed primary.
    /// If a k8s shard answers PING but stays `cluster_state:fail` for more
    /// than 30 s its topology watcher is stuck, so its pod is restarted once;
    /// the replacement does a fresh EndpointSlice LIST and converges.
    ///
    /// On bare, also fails if another process answers on a shard's port.
    pub async fn wait_for_healthy(&self, timeout: Duration) -> anyhow::Result<()> {
        let deadline = Instant::now() + timeout;
        for shard in &self.shards {
            let mut alive_since: Option<Instant> = None;
            let mut restarted = false;
            loop {
                if Instant::now() >= deadline {
                    return Err(self
                        .diag(&format!(
                            "shard {} on port {} did not become healthy within {timeout:?}",
                            shard.shard_id, shard.port
                        ))
                        .await);
                }
                let alive = shard.is_alive().await;
                if alive && shard.cluster_state_ok().await {
                    break;
                }
                if alive && self.backend == Backend::K8s {
                    match alive_since {
                        None => alive_since = Some(Instant::now()),
                        Some(since) if !restarted && since.elapsed() > Duration::from_secs(30) => {
                            eprintln!(
                                "[k8s] shard {} alive but cluster_state:fail for >30s; \
                                 restarting pod",
                                shard.shard_id
                            );
                            shard.kill();
                            alive_since = None;
                            restarted = true;
                        }
                        Some(_) => {}
                    }
                } else {
                    alive_since = None;
                }
                sleep(POLL).await;
            }
            match tokio::time::timeout_at(deadline, shard.check_identity()).await {
                Ok(result) => result?,
                Err(_) => {
                    return Err(self
                        .diag(&format!(
                            "shard {} on port {}: identity check did not finish within {timeout:?}",
                            shard.shard_id, shard.port
                        ))
                        .await)
                }
            }
        }
        Ok(())
    }

    /// Map every slot to its owning shard, from the live `CLUSTER SLOTS`.
    ///
    /// Treats the server as a black box: each range's advertised primary is
    /// resolved through the node map, so this tracks whatever slot assignment
    /// the server uses, contiguous or not.
    pub async fn slot_to_shard_map(&self) -> anyhow::Result<HashMap<u16, usize>> {
        let mut map = HashMap::new();
        for range in self.shards[0].cluster_slots().await? {
            let addr = format!("{}:{}", range.primary.0, range.primary.1);
            let owner = self
                .shard_for_address(&addr)
                .await
                .ok_or_else(|| anyhow!("CLUSTER SLOTS advertised unknown primary {addr}"))?;
            for slot in range.start..=range.end {
                map.insert(slot, owner.shard_id);
            }
        }
        Ok(map)
    }

    /// The slot ranges `CLUSTER SLOTS` gives shard `shard_id`, merged where
    /// adjacent and in order, as CLUSTER SHARDS lists them.
    pub async fn slot_ranges_of(&self, shard_id: usize) -> anyhow::Result<Vec<(u16, u16)>> {
        let mut owned: Vec<u16> = self
            .slot_to_shard_map()
            .await?
            .into_iter()
            .filter(|&(_, shard)| shard == shard_id)
            .map(|(slot, _)| slot)
            .collect();
        owned.sort_unstable();
        let mut ranges: Vec<(u16, u16)> = Vec::new();
        for slot in owned {
            match ranges.last_mut() {
                Some((_, end)) if *end + 1 == slot => *end = slot,
                _ => ranges.push((slot, slot)),
            }
        }
        Ok(ranges)
    }

    /// Group entries by owning shard (index = shard id), reading ownership
    /// from the live cluster via `CLUSTER KEYSLOT` + `CLUSTER SLOTS`.
    pub async fn classify_keys_by_shard(&self, keys: &[Entry]) -> anyhow::Result<Vec<Vec<Entry>>> {
        let slot_to_shard = self.slot_to_shard_map().await?;
        let mut by_shard = vec![Vec::new(); self.shards.len()];
        for entry in keys {
            let slot = self.shards[0].keyslot(&entry.key).await?;
            let owner = *slot_to_shard
                .get(&slot)
                .ok_or_else(|| anyhow!("slot {slot} not covered by CLUSTER SLOTS"))?;
            by_shard[owner].push(entry.clone());
        }
        Ok(by_shard)
    }

    /// The (primary, replicas) that `CLUSTER SLOTS` advertises for a shard.
    pub async fn endpoints_for_shard(
        &self,
        ranges: &[SlotRange],
        shard_id: usize,
    ) -> anyhow::Result<(Addr, Vec<Addr>)> {
        for r in ranges {
            let addr = format!("{}:{}", r.primary.0, r.primary.1);
            if self
                .shard_for_address(&addr)
                .await
                .is_some_and(|s| s.shard_id == shard_id)
            {
                return Ok((r.primary.clone(), r.replicas.clone()));
            }
        }
        bail!("shard {shard_id} not present in CLUSTER SLOTS")
    }

    pub fn kill_shard(&self, shard_id: usize) {
        self.shards[shard_id].kill();
    }

    pub fn restart_shard(&self, shard_id: usize) -> anyhow::Result<()> {
        self.shards[shard_id].restart()
    }

    /// Print CLUSTER INFO, BRR STATUS, and recent logs for every shard, and
    /// return a timeout error carrying `message`.
    pub async fn diag(&self, message: &str) -> anyhow::Error {
        for s in &self.shards {
            eprintln!("\n=== shard {} ({}:{}) ===", s.shard_id, s.host, s.port);
            match s.cluster_info().await {
                Ok(info) => eprintln!("  CLUSTER INFO: {}", info.trim()),
                Err(err) => eprintln!("  CLUSTER INFO failed: {err}"),
            }
            match s.status_json().await {
                Some(json) => eprintln!("  BRR STATUS: {json}"),
                None => eprintln!("  BRR STATUS: unavailable"),
            }
            print_tail("log", &s.logs(), 40);
        }
        anyhow!("timed out: {message}")
    }

    /// Print pods, EndpointSlices, CLUSTER SLOTS, and shard-0 logs for a
    /// k8s shard whose topology assertion failed. No-op on bare.
    pub async fn dump_k8s_shard_diag(&self, shard_id: usize) {
        let Some(env) = &self.k8s else {
            return;
        };
        let ctx = &env.context;
        eprintln!("\n=== k8s diagnostics for shard {shard_id} ===");
        let pods = kubectl(
            ctx,
            &[
                "get",
                "pods",
                "-l",
                &k8s::shard_label(shard_id),
                "-o",
                "wide",
                "--no-headers",
            ],
            0,
        );
        eprintln!("--- pods ---\n{}", String::from_utf8_lossy(&pods.stdout));
        let slices = kubectl(
            ctx,
            &[
                "get",
                "endpointslices",
                "-l",
                &format!("kubernetes.io/service-name=brr-shard-{shard_id}"),
                "-o",
                "yaml",
            ],
            0,
        );
        eprintln!(
            "--- endpointslices ---\n{}",
            String::from_utf8_lossy(&slices.stdout)
        );
        match self.shards[0].cluster_slots().await {
            Ok(ranges) => eprintln!("--- CLUSTER SLOTS ---\n{ranges:#?}"),
            Err(err) => eprintln!("--- CLUSTER SLOTS failed: {err}"),
        }
        print_tail("brr logs (shard 0)", &self.shards[0].logs(), 30);
    }
}

fn print_tail(title: &str, text: &str, n: usize) {
    if text.is_empty() {
        return;
    }
    eprintln!("  --- {title} (last {n} lines) ---");
    let lines: Vec<&str> = text.lines().collect();
    for line in &lines[lines.len().saturating_sub(n)..] {
        eprintln!("    {line}");
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        if let Some(env) = &self.k8s {
            // Fire the deletes; the next cluster start waits for termination.
            k8s::delete_brr_resources(env);
            return;
        }
        for shard in self.shards.iter().chain(self.replicas.iter().flatten()) {
            shard.stop();
        }
    }
}

#[cfg(test)]
mod tests;
