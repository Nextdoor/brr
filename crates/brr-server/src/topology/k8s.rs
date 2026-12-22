use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::IpAddr;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use arc_swap::ArcSwap;
use futures::stream::BoxStream;
use futures::StreamExt;
use k8s_openapi::api::discovery::v1::EndpointSlice;
use kube::api::Api;
use kube::core::{Expression, Selector};
use kube::runtime::watcher::Event;
use kube::runtime::{reflector, watcher, WatchStreamExt};
use kube::Client;
use tracing::{debug, info, warn};

#[cfg(test)]
use super::config::KubernetesConfig;
use super::config::{IpFamily, KubernetesTopologyConfig, PreferredEndpointType};
use super::types::{compute_slot_ranges, Node, NodeHealth, Shard, SlotMap, Topology};

#[derive(Debug, Default)]
struct EndpointDiscovery {
    endpoints_by_service: HashMap<String, Vec<DiscoveredEndpoint>>,
}

/// Pin the local node into its own shard regardless of EndpointSlice state.
///
/// Without a pin, when the kubelet reacts to our `/startup` flipping to 503
/// (during graceful shutdown) it removes us from the EndpointSlice and the
/// watcher then drops us from the local [`Topology`] — in-flight commands
/// would then fail self-node lookup and return `CLUSTERDOWN` instead of the
/// documented graceful close. With a pin, the watcher continues to apply
/// updates (so other shards' state changes still propagate to clients
/// being drained), but self is always present in our own shard. If self is
/// already in the discovered set, the pin does not add it again; if
/// present but marked `Failed` (e.g. via the `discovered.is_empty()`
/// fallback that copies the previous shard with all-Failed health), the
/// pin promotes self back to `Online`. A pin that knows its own IP replaces
/// self's whole entry. If self is missing, it is appended as a replica with
/// `Online` health.
#[derive(Clone, Debug)]
pub struct SelfPin {
    pub shard_id: u32,
    pub node: Node,
}

/// Ensure the local node is present and `Online` in `shard`.
///
/// A pin that knows its IP (from the downward API) supplies the whole entry:
/// a pod keeps its IPs for its lifetime, while the shard may hold a bootstrap
/// placeholder with no IP, or an EndpointSlice entry left over from the
/// previous pod of the same StatefulSet ordinal, with that pod's IP.
///
/// Without an IP in the pin, the discovered entry is used, or, when self is
/// missing from discovery, the entry `previous_shard` had, so self keeps
/// advertising the endpoint it was last discovered with.
fn ensure_self_in_shard(shard: &mut Shard, self_node: &Node, previous_shard: Option<&Shard>) {
    let pinned = |known: Option<&Node>| Node {
        health: NodeHealth::Online,
        ..known
            .filter(|_| self_node.ip.is_none())
            .unwrap_or(self_node)
            .clone()
    };
    for node in shard.nodes_mut() {
        if node.id == self_node.id {
            *node = pinned(Some(node));
            return;
        }
    }
    let previous =
        previous_shard.and_then(|shard| shard.nodes().find(|node| node.id == self_node.id));
    shard.replicas.push(pinned(previous));
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DiscoveredEndpoint {
    hostname: String,
    dns_name: String,
    /// IP addresses published for the pod, across every slice that lists it
    /// (dual-stack Services publish one slice per address family). When some
    /// of those entries are ready, only theirs.
    addresses: Vec<IpAddr>,
    ready: bool,
}

trait KubernetesTopologyView: Send + Sync {
    fn shard_count(&self) -> usize;
    fn num_slot_groups(&self) -> u32;
    fn namespace(&self) -> &str;
    fn default_port(&self) -> u16;
    fn cluster_domain(&self) -> &str;
    fn preferred_endpoint_type(&self) -> PreferredEndpointType;
    fn ip_family(&self) -> IpFamily;
    fn shards(&self) -> &[super::config::KubernetesShardConfig];
}

#[cfg(test)]
impl KubernetesTopologyView for KubernetesConfig {
    fn shard_count(&self) -> usize {
        self.shards.len()
    }

    fn num_slot_groups(&self) -> u32 {
        crate::config::DEFAULT_NUM_SLOT_GROUPS
    }

    fn namespace(&self) -> &str {
        &self.namespace
    }

    fn default_port(&self) -> u16 {
        self.port
    }

    fn cluster_domain(&self) -> &str {
        &self.cluster_domain
    }

    fn preferred_endpoint_type(&self) -> PreferredEndpointType {
        self.preferred_endpoint_type
    }

    fn ip_family(&self) -> IpFamily {
        self.ip_family
    }

    fn shards(&self) -> &[super::config::KubernetesShardConfig] {
        &self.shards
    }
}

impl KubernetesTopologyView for KubernetesTopologyConfig {
    fn shard_count(&self) -> usize {
        self.shard_count
    }

    fn num_slot_groups(&self) -> u32 {
        self.num_slot_groups
    }

    fn namespace(&self) -> &str {
        &self.namespace
    }

    fn default_port(&self) -> u16 {
        self.port
    }

    fn cluster_domain(&self) -> &str {
        &self.cluster_domain
    }

    fn preferred_endpoint_type(&self) -> PreferredEndpointType {
        self.preferred_endpoint_type
    }

    fn ip_family(&self) -> IpFamily {
        self.ip_family
    }

    fn shards(&self) -> &[super::config::KubernetesShardConfig] {
        &self.shards
    }
}

/// Validate K8s shard configs and build the shared slot map.
///
/// Slot ranges are computed from the shard count — they are never read from
/// config. This function validates service names and returns a shared
/// `SlotMap` that will be reused across all topology rebuilds.
fn validate_and_build_slot_map(config: &dyn KubernetesTopologyView) -> Result<Arc<SlotMap>> {
    if config.shards().is_empty() {
        bail!("kubernetes topology config must have at least one shard");
    }

    let mut seen_services: HashMap<&str, usize> = HashMap::new();
    for (idx, shard_cfg) in config.shards().iter().enumerate() {
        if shard_cfg.service.is_empty() {
            bail!(
                "kubernetes shard {} must have a non-empty service name",
                idx
            );
        }
        if let Some(&prev_idx) = seen_services.get(shard_cfg.service.as_str()) {
            bail!(
                "kubernetes shards {} and {} both reference service '{}'; \
                 each shard must use a distinct headless Service",
                prev_idx,
                idx,
                shard_cfg.service
            );
        }
        seen_services.insert(&shard_cfg.service, idx);
    }

    Ok(Arc::new(SlotMap::for_equal_shards(
        config.shard_count(),
        config.num_slot_groups(),
    )?))
}

/// Build a `Topology` from K8s config, endpoint addresses, and a shared slot map.
///
/// The slot map is reused across rebuilds — only node assignments change.
/// Slot ranges are computed from the shard count. Port is taken from the shard
/// config, falling back to the global `KubernetesConfig` port.
fn build_topology(
    config: &dyn KubernetesTopologyView,
    discovery_by_service: &HashMap<String, Vec<DiscoveredEndpoint>>,
    previous: Option<&Topology>,
    slot_map: Arc<SlotMap>,
    self_pin: Option<&SelfPin>,
) -> Result<Topology> {
    let mut shards = Vec::with_capacity(config.shard_count());
    let slot_ranges = compute_slot_ranges(config.shard_count(), config.num_slot_groups())?;

    for (idx, shard_cfg) in config.shards().iter().enumerate() {
        let port = shard_cfg.port.unwrap_or(config.default_port());
        let discovered = discovery_by_service
            .get(&shard_cfg.service)
            .map_or(&[][..], Vec::as_slice);

        let shard = if discovered.is_empty() {
            if let Some(previous_shard) = previous.and_then(|topology| topology.shards.get(idx)) {
                let mut shard = previous_shard.clone();
                shard.id = idx as u32;
                shard.slots = slot_ranges[idx].clone();
                for node in shard.nodes_mut() {
                    node.health = NodeHealth::Failed;
                }
                shard
            } else {
                // No discovered endpoints and no prior identity — bootstrap
                // with a placeholder so startup can proceed when peer shards
                // have not yet scheduled any pods. The placeholder names the
                // StatefulSet's ordinal-0 pod so the DNS identity matches
                // what the watcher will observe once pods come up. Failed
                // health keeps routing unavailable until discovery replaces
                // the placeholder with real endpoints.
                placeholder_shard(
                    idx,
                    &shard_cfg.service,
                    config.namespace(),
                    config.cluster_domain(),
                    port,
                    slot_ranges[idx].clone(),
                )
            }
        } else {
            let mut nodes: Vec<Node> = discovered
                .iter()
                .map(|endpoint| discovered_node(config, endpoint, port))
                .collect();

            let primary_idx = nodes.iter().position(Node::is_online).unwrap_or(0);
            let primary = nodes.remove(primary_idx);
            let replicas = nodes;

            Shard {
                id: idx as u32,
                slots: slot_ranges[idx].clone(),
                primary,
                replicas,
            }
        };

        let mut shard = shard;
        if let Some(pin) = self_pin {
            if pin.shard_id as usize == idx {
                let previous_shard = previous.and_then(|topology| topology.shards.get(idx));
                ensure_self_in_shard(&mut shard, &pin.node, previous_shard);
            }
        }
        shards.push(shard);
    }

    Topology::try_with_slot_map(shards, slot_map)
}

/// Build the topology [`Node`] for a discovered endpoint.
///
/// The node ID is always the pod's DNS name and port: pod IPs change when a
/// pod is rescheduled, and the ID must stay stable for self lookup and for
/// clients that key on it. Only the advertised endpoint follows
/// `preferred_endpoint_type`.
fn discovered_node(
    config: &dyn KubernetesTopologyView,
    endpoint: &DiscoveredEndpoint,
    port: u16,
) -> Node {
    let (host, ip) = pod_endpoint(
        config.preferred_endpoint_type(),
        config.ip_family(),
        &endpoint.dns_name,
        &endpoint.addresses,
    );
    Node {
        id: format!("{}:{}", endpoint.dns_name, port),
        host,
        port,
        health: if endpoint.ready {
            NodeHealth::Online
        } else {
            NodeHealth::Failed
        },
        ip,
        hostname: Some(endpoint.dns_name.clone()),
    }
}

/// Choose the endpoint to advertise for a pod, and the IP to report for it.
///
/// The IP is the pod's address of the configured family, or else any address
/// it has: the CLUSTER replies have an `ip` field to fill either way. In IP
/// mode the endpoint is the address of the configured family. When the pod
/// has none, it falls back to the DNS name, which still routes, and logs why.
pub(crate) fn pod_endpoint(
    preferred: PreferredEndpointType,
    ip_family: IpFamily,
    dns_name: &str,
    addresses: &[IpAddr],
) -> (String, Option<IpAddr>) {
    let family_ip = addresses.iter().copied().find(|ip| ip_family.matches(*ip));
    let host = match (preferred, family_ip) {
        (PreferredEndpointType::Ip, Some(ip)) => ip.to_string(),
        (PreferredEndpointType::Ip, None) => {
            // This runs for every pod on every topology rebuild, and a family
            // mismatch is usually cluster-wide, so only the first is a warning.
            static WARNED: std::sync::Once = std::sync::Once::new();
            let mut first = false;
            WARNED.call_once(|| first = true);
            if first {
                warn!(
                    pod = dns_name,
                    ?ip_family,
                    "pod has no address of the configured IP family; advertising its DNS \
                     name instead (further occurrences are logged at debug level)"
                );
            } else {
                debug!(
                    pod = dns_name,
                    ?ip_family,
                    "pod has no address of the configured IP family; advertising its DNS name"
                );
            }
            dns_name.to_string()
        }
        (PreferredEndpointType::Hostname, _) => dns_name.to_string(),
    };
    (host, family_ip.or_else(|| addresses.first().copied()))
}

/// Extract sorted hostname-based endpoint identities from EndpointSlices.
///
/// Every endpoint must have a hostname so the topology can preserve stable
/// StatefulSet identity across readiness changes. Endpoints are sorted by
/// hostname, which gives ordinal ordering for StatefulSet pods and lets brr
/// elect the first ready ordinal as the current primary.
///
/// `cluster_domain` is the kubelet-configured DNS suffix (typically
/// `cluster.local`) and is appended so advertised hostnames are FQDNs that
/// compose with TLS SAN matching, Istio sidecar egress allowlists, and any
/// other layer that does literal hostname matching.
fn extract_endpoints<'a>(
    slices: impl IntoIterator<Item = &'a EndpointSlice>,
    service: &str,
    namespace: &str,
    cluster_domain: &str,
) -> Result<Vec<DiscoveredEndpoint>> {
    let mut endpoints: Vec<DiscoveredEndpoint> = Vec::new();

    for slice in slices {
        for endpoint in &slice.endpoints {
            let ready = endpoint
                .conditions
                .as_ref()
                .and_then(|c| c.ready)
                .unwrap_or(true); // nil ready = true per K8s spec

            let hostname = endpoint.hostname.as_ref().with_context(|| {
                format!(
                    "service {} returned an endpoint without hostname; \
                     Kubernetes topology requires StatefulSet hostname identity",
                    service
                )
            })?;

            let dns_name = format!("{hostname}.{service}.{namespace}.svc.{cluster_domain}");
            // FQDN-typed slices carry names, not IPs; parsing skips them.
            let addresses = endpoint
                .addresses
                .iter()
                .filter_map(|address| address.parse::<IpAddr>().ok())
                .collect();
            endpoints.push(DiscoveredEndpoint {
                hostname: hostname.clone(),
                dns_name,
                addresses,
                ready,
            });
        }
    }

    // Deduplicate by hostname. Kubernetes can split a service's endpoints
    // across multiple EndpointSlices, and the same pod may transiently
    // appear in more than one slice during controller reconciliation.
    // When duplicates exist, prefer the ready copy. Addresses are merged
    // across copies of the same readiness: dual-stack Services list each pod
    // once per family. An unready copy's addresses are dropped when a ready
    // one exists, since they may belong to the replaced pod of that ordinal.
    {
        let mut seen: HashMap<String, usize> = HashMap::new();
        let mut deduped: Vec<DiscoveredEndpoint> = Vec::with_capacity(endpoints.len());
        for ep in endpoints {
            if let Some(&idx) = seen.get(&ep.hostname) {
                let kept = &mut deduped[idx];
                match (kept.ready, ep.ready) {
                    (false, true) => *kept = ep,
                    (true, false) => {}
                    _ => {
                        for address in ep.addresses {
                            if !kept.addresses.contains(&address) {
                                kept.addresses.push(address);
                            }
                        }
                    }
                }
            } else {
                seen.insert(ep.hostname.clone(), deduped.len());
                deduped.push(ep);
            }
        }
        endpoints = deduped;
    }

    // Sort by StatefulSet ordinal for deterministic ordering.
    //
    // StatefulSet hostnames follow the pattern `{name}-{ordinal}`. A plain
    // lexicographic sort breaks at 10+ replicas because "pod-10" < "pod-9".
    // Extract the numeric suffix and sort numerically, falling back to
    // lexicographic order if the hostname doesn't end with a number.
    endpoints.sort_by(
        |a, b| match (extract_ordinal(&a.hostname), extract_ordinal(&b.hostname)) {
            (Some((prefix_a, ord_a)), Some((prefix_b, ord_b))) if prefix_a == prefix_b => {
                ord_a.cmp(&ord_b)
            }
            _ => a.hostname.cmp(&b.hostname),
        },
    );
    Ok(endpoints)
}

/// Extract the StatefulSet ordinal from a hostname like `brr-shard0-3`.
///
/// Returns `Some((prefix, ordinal))` where prefix is the part before the
/// last `-` and ordinal is the parsed number. Returns `None` if the
/// hostname doesn't match the `{name}-{number}` pattern.
fn extract_ordinal(hostname: &str) -> Option<(&str, u64)> {
    let dash = hostname.rfind('-')?;
    let prefix = &hostname[..dash];
    let ordinal: u64 = hostname[dash + 1..].parse().ok()?;
    Some((prefix, ordinal))
}

/// Build a placeholder shard for a service that hasn't produced any
/// discovered endpoints yet.
///
/// The placeholder identifies the StatefulSet's ordinal-0 pod so its DNS
/// name matches what the watcher will observe once the pod exists. Health
/// is [`NodeHealth::Failed`] so the shard is unavailable for routing until
/// real discovery replaces it.
fn placeholder_shard(
    idx: usize,
    service: &str,
    namespace: &str,
    cluster_domain: &str,
    port: u16,
    slot_ranges: Vec<(u16, u16)>,
) -> Shard {
    let host = format!("{service}-0.{service}.{namespace}.svc.{cluster_domain}");
    let id = format!("{host}:{port}");
    Shard {
        id: idx as u32,
        slots: slot_ranges,
        primary: Node {
            id,
            host: host.clone(),
            port,
            health: NodeHealth::Failed,
            ip: None,
            hostname: Some(host),
        },
        replicas: Vec::new(),
    }
}

/// Log a warning listing shard services that had no discovered endpoints at
/// startup. These shards bootstrap with placeholders and become available
/// once their pods are observed.
fn warn_missing_initial_services(
    config: &dyn KubernetesTopologyView,
    discovery_by_service: &HashMap<String, Vec<DiscoveredEndpoint>>,
) {
    let missing: Vec<&str> = config
        .shards()
        .iter()
        .filter(|shard_cfg| {
            discovery_by_service
                .get(&shard_cfg.service)
                .is_none_or(Vec::is_empty)
        })
        .map(|shard_cfg| shard_cfg.service.as_str())
        .collect();

    if !missing.is_empty() {
        warn!(
            missing_services = ?missing,
            "starting kubernetes topology with placeholder shards; routing to these \
             shards will be unavailable until their endpoints are discovered"
        );
    }
}

#[derive(Debug)]
pub struct K8sWatcherHandle {
    _shutdown_tx: tokio::sync::watch::Sender<()>,
}

pub async fn start_k8s_watcher(
    config: KubernetesTopologyConfig,
    topology: Arc<ArcSwap<Topology>>,
    self_pin: Option<SelfPin>,
) -> Result<K8sWatcherHandle> {
    let client = Client::try_default()
        .await
        .context("failed to create Kubernetes client")?;
    start_k8s_watcher_with_client(config, topology, client, self_pin).await
}

async fn start_k8s_watcher_with_client(
    config: KubernetesTopologyConfig,
    topology: Arc<ArcSwap<Topology>>,
    client: Client,
    self_pin: Option<SelfPin>,
) -> Result<K8sWatcherHandle> {
    let slot_map =
        validate_and_build_slot_map(&config).context("invalid kubernetes topology config")?;

    let api: Api<EndpointSlice> = Api::namespaced(client, &config.namespace);

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(());

    let mut watcher_config = watcher::Config::default()
        .labels_from(&shard_service_selector(&config.shards))
        .any_semantic();
    watcher_config.page_size = None;

    let (store, writer) = reflector::store::<EndpointSlice>();
    let mut stream = reflector(writer, watcher(api, watcher_config).default_backoff()).boxed();

    loop {
        match stream.next().await {
            Some(Ok(Event::InitDone)) => break,
            Some(Ok(_)) => {}
            Some(Err(e)) => {
                return Err(anyhow::Error::new(e)
                    .context("failed initial EndpointSlice sync for kubernetes topology"))
            }
            None => bail!("EndpointSlice watch stream ended before its initial sync completed"),
        }
    }

    let (initial_discovery, initial_topology) = rebuild_from_store(
        &store,
        &config,
        None,
        Arc::clone(&slot_map),
        self_pin.as_ref(),
    )?;
    warn_missing_initial_services(&config, &initial_discovery.endpoints_by_service);
    log_topology_changes(None, &initial_topology);
    topology.store(Arc::new(initial_topology));

    info!(
        services = ?config.shards.iter().map(|s| s.service.as_str()).collect::<Vec<_>>(),
        namespace = %config.namespace,
        "started kubernetes topology watch"
    );

    tokio::spawn(async move {
        run_topology_updates(
            stream,
            store,
            config,
            topology,
            slot_map,
            shutdown_rx,
            self_pin,
        )
        .await;
    });

    Ok(K8sWatcherHandle {
        _shutdown_tx: shutdown_tx,
    })
}

const SERVICE_NAME_LABEL: &str = "kubernetes.io/service-name";

fn shard_service_selector(shards: &[super::config::KubernetesShardConfig]) -> Selector {
    Selector::from_iter([Expression::In(
        SERVICE_NAME_LABEL.to_string(),
        shards
            .iter()
            .map(|shard_cfg| shard_cfg.service.clone())
            .collect(),
    )])
}

fn discovery_from_slices<'a>(
    slices: impl IntoIterator<Item = &'a EndpointSlice>,
    config: &dyn KubernetesTopologyView,
) -> Result<EndpointDiscovery> {
    let mut grouped: HashMap<&str, Vec<&EndpointSlice>> = HashMap::new();
    for slice in slices {
        if let Some(service) = slice
            .metadata
            .labels
            .as_ref()
            .and_then(|labels| labels.get(SERVICE_NAME_LABEL))
        {
            grouped.entry(service.as_str()).or_default().push(slice);
        }
    }

    let mut result = EndpointDiscovery::default();
    for shard_cfg in config.shards() {
        let Some(service_slices) = grouped.get(shard_cfg.service.as_str()) else {
            continue;
        };
        let discovered_endpoints = extract_endpoints(
            service_slices.iter().copied(),
            &shard_cfg.service,
            config.namespace(),
            config.cluster_domain(),
        )
        .with_context(|| {
            format!(
                "failed to interpret EndpointSlices for service {}",
                shard_cfg.service
            )
        })?;
        debug!(
            service = shard_cfg.service,
            endpoints = discovered_endpoints
                .iter()
                .filter(|endpoint| endpoint.ready)
                .count(),
            discovered_endpoints = discovered_endpoints.len(),
            "observed endpoints"
        );
        result
            .endpoints_by_service
            .insert(shard_cfg.service.clone(), discovered_endpoints);
    }

    Ok(result)
}

fn rebuild_from_store(
    store: &reflector::Store<EndpointSlice>,
    config: &dyn KubernetesTopologyView,
    previous: Option<&Topology>,
    slot_map: Arc<SlotMap>,
    self_pin: Option<&SelfPin>,
) -> Result<(EndpointDiscovery, Topology)> {
    let slices = store.state();
    let discovery = discovery_from_slices(slices.iter().map(|slice| &**slice), config)?;
    let topology = build_topology(
        config,
        &discovery.endpoints_by_service,
        previous,
        slot_map,
        self_pin,
    )?;
    Ok((discovery, topology))
}

async fn run_topology_updates(
    mut stream: BoxStream<'static, Result<Event<EndpointSlice>, watcher::Error>>,
    store: reflector::Store<EndpointSlice>,
    config: KubernetesTopologyConfig,
    topology: Arc<ArcSwap<Topology>>,
    slot_map: Arc<SlotMap>,
    mut shutdown_rx: tokio::sync::watch::Receiver<()>,
    self_pin: Option<SelfPin>,
) {
    loop {
        let event = tokio::select! {
            event = stream.next() => event,
            _ = shutdown_rx.changed() => {
                info!("shutting down EndpointSlice watch");
                return;
            }
        };

        match event {
            Some(Ok(Event::Apply(_) | Event::Delete(_) | Event::InitDone)) => {
                let current = topology.load();
                match rebuild_from_store(
                    &store,
                    &config,
                    Some(current.as_ref()),
                    Arc::clone(&slot_map),
                    self_pin.as_ref(),
                ) {
                    Ok((_, new_topology)) => {
                        if new_topology.shards == current.shards {
                            debug!("EndpointSlice event did not change topology");
                        } else {
                            info!(
                                shards = new_topology.shards.len(),
                                "topology updated from EndpointSlice change"
                            );
                            log_topology_changes(Some(&current), &new_topology);
                            topology.store(Arc::new(new_topology));
                        }
                    }
                    Err(e) => {
                        warn!(
                            error = %e,
                            "failed to rebuild topology from observed EndpointSlices, \
                             keeping last known state"
                        );
                    }
                }
            }
            Some(Ok(Event::Init | Event::InitApply(_))) => {}
            Some(Err(e)) => {
                warn!(error = %e, "EndpointSlice watch error, stream will retry");
            }
            None => {
                warn!("EndpointSlice watch stream ended, topology will no longer update");
                return;
            }
        }
    }
}

/// Log a human-readable description of how `next` differs from `prev`.
///
/// On the initial topology (`prev` is `None`), emits one compact line per
/// shard. On updates, emits one line per shard that actually changed,
/// describing the specific differences (primary moved, health flipped,
/// replicas added/removed, slots rebalanced).
fn log_topology_changes(prev: Option<&Topology>, next: &Topology) {
    let prev_by_id: BTreeMap<u32, &Shard> = prev
        .map(|t| t.shards.iter().map(|s| (s.id, s)).collect())
        .unwrap_or_default();
    let next_by_id: BTreeMap<u32, &Shard> = next.shards.iter().map(|s| (s.id, s)).collect();

    let mut ids: BTreeSet<u32> = prev_by_id.keys().copied().collect();
    ids.extend(next_by_id.keys().copied());

    for id in ids {
        match (prev_by_id.get(&id), next_by_id.get(&id)) {
            (None, Some(new)) => {
                let action = if prev.is_none() {
                    "shard"
                } else {
                    "shard added"
                };
                info!(
                    shard_id = id,
                    primary = %new.primary.id,
                    primary_host = %new.primary.host,
                    primary_health = ?new.primary.health,
                    replicas = new.replicas.len(),
                    slots = %format_slot_ranges(&new.slots),
                    "{action}"
                );
            }
            (Some(old), None) => {
                info!(
                    shard_id = id,
                    last_primary = %old.primary.id,
                    "shard removed"
                );
            }
            (Some(old), Some(new)) => {
                let changes = describe_shard_changes(old, new);
                if !changes.is_empty() {
                    info!(shard_id = id, changes = %changes, "shard changed");
                }
            }
            (None, None) => {}
        }
    }
}

/// Format inclusive slot ranges as e.g. `0-5631,8192-10239`.
fn format_slot_ranges(slots: &[(u16, u16)]) -> String {
    slots
        .iter()
        .map(|(start, end)| {
            if start == end {
                format!("{start}")
            } else {
                format!("{start}-{end}")
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// Build a comma-separated list of human-readable shard differences.
fn describe_shard_changes(old: &Shard, new: &Shard) -> String {
    let mut parts: Vec<String> = Vec::new();

    if old.primary.id != new.primary.id {
        parts.push(format!("primary {} → {}", old.primary.id, new.primary.id));
    } else if old.primary.health != new.primary.health {
        parts.push(format!(
            "primary-health {:?} → {:?}",
            old.primary.health, new.primary.health
        ));
    }

    let old_replicas: HashMap<&str, &Node> =
        old.replicas.iter().map(|r| (r.id.as_str(), r)).collect();
    let new_replicas: HashMap<&str, &Node> =
        new.replicas.iter().map(|r| (r.id.as_str(), r)).collect();

    let mut added: Vec<&str> = new_replicas
        .keys()
        .filter(|id| !old_replicas.contains_key(*id))
        .copied()
        .collect();
    added.sort_unstable();
    for id in added {
        parts.push(format!("added replica {id}"));
    }

    let mut removed: Vec<&str> = old_replicas
        .keys()
        .filter(|id| !new_replicas.contains_key(*id))
        .copied()
        .collect();
    removed.sort_unstable();
    for id in removed {
        parts.push(format!("removed replica {id}"));
    }

    let mut health_flips: Vec<String> = new_replicas
        .iter()
        .filter_map(|(id, new_rep)| {
            old_replicas.get(id).and_then(|old_rep| {
                (old_rep.health != new_rep.health)
                    .then(|| format!("replica {id} {:?} → {:?}", old_rep.health, new_rep.health))
            })
        })
        .collect();
    health_flips.sort();
    parts.extend(health_flips);

    // A replaced pod keeps its ID but gets a new IP, which clients are sent to.
    for new_node in new.nodes() {
        if let Some(old_node) = old.nodes().find(|node| node.id == new_node.id) {
            if old_node.ip != new_node.ip && old_node.host == new_node.host {
                parts.push(format!(
                    "ip of {} {:?} → {:?}",
                    new_node.id, old_node.ip, new_node.ip
                ));
            }
            if old_node.host != new_node.host {
                parts.push(format!(
                    "endpoint of {} {} → {}",
                    new_node.id, old_node.host, new_node.host
                ));
            }
        }
    }

    if old.slots != new.slots {
        parts.push(format!(
            "slots {} → {}",
            format_slot_ranges(&old.slots),
            format_slot_ranges(&new.slots)
        ));
    }

    parts.join(", ")
}

#[cfg(test)]
mod tests;
