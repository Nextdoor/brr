//! Metrics initialization and pre-resolved handles for BRR.
//!
//! Uses the [`metrics`] facade so call sites are backend-agnostic. Two exporters
//! can run together via a [`metrics_util`] fanout: **Prometheus** (pull) and
//! **DogStatsD** (push). The hot data-plane latencies never reach the exporters
//! as histograms — the per-worker aggregator summarises them into a gauge
//! family (`<name>.p50` … `.p99`, `.avg`, `.max`) on flush. The few cold
//! control-plane histograms flow to the exporters natively (a Prometheus
//! rolling summary; a DogStatsD histogram).
//!
//! ```ignore
//! let prometheus_handle = brr_metrics::init(&config.metrics.to_init());
//! brr_metrics::get().connections_total.increment(1);
//! ```
//!
//! Handles are pre-resolved at init, so recording is a single atomic op
//! (~5-10 ns); with no recorder installed they are no-ops at the same cost.
//!
//! # Structure: substrate vs. catalog
//!
//! brr-metrics holds both the generic recording substrate and the BRR-specific
//! catalog, kept apart along the module boundary:
//!
//! - `recorder` — generic, BRR-agnostic aggregation beneath the facade: the
//!   crate-internal `recorder::aggregator` (per-worker accumulator for the
//!   hottest metrics) and its histogram → gauge-family summarisation, plus the
//!   prefix/fanout layers wired in [`init`].
//! - `catalog` — every BRR metric, organised by domain (`command`, [`sstfile`],
//!   `connection`, `server`, [`storage`], [`download`]). The eagerly-resolved
//!   [`Metrics`] handles from [`get`] live here; the label enums
//!   ([`ConnectionErrorKind`], [`ServerPhaseKind`], …) and [`CmdTimer`] are
//!   re-exported at the crate root.
//!
//! To stay a dependency leaf, brr-metrics owns every label as an enum (or
//! `&str`/`u16`), never importing a domain type; emitting crates depend on it,
//! not the reverse.

// The recording substrate: generic, BRR-agnostic aggregation layers (see crate
// docs and `recorder`).
mod recorder;

// The metric catalog: every BRR metric's definition (name, labels, description,
// handles), organised by domain. Emission and resolution timing stay in the
// owning crate. See `catalog`.
mod catalog;
// Domains consumers reach into by path. command/connection/server are reached
// only through the item re-exports below, so their modules stay crate-internal.
pub use catalog::command::{CmdKind, CmdTimer, KeyspaceAccessMetrics};
pub use catalog::connection::ConnectionErrorKind;
pub use catalog::server::ServerPhaseKind;
pub use catalog::sstfile::CacheResult;
pub use catalog::stall::{StallCause, StallMetrics};
pub use catalog::{connection, data_plane, download, sstfile, stall, storage};

// Re-exported facade handle types so consumers name them as `brr_metrics::*`
// and so handles passed/cloned across crates keep one type identity.
pub use metrics::{Counter, Gauge, Histogram};

use std::sync::OnceLock;

use metrics::{Key, KeyName, Label, Metadata, Recorder, SharedString, Unit};
pub use metrics_exporter_prometheus::PrometheusHandle;

// ============================================================================
// Underscore-separated prefix layer
// ============================================================================

/// Like [`metrics_util::layers::Prefix`] but uses `_` instead of `.` as separator
/// and converts dots in base names to underscores.
///
/// Prometheus convention is `brr_connection_active` (underscore), while DogStatsD
/// uses `brr.connection.active` (dot, set via `set_global_prefix`). This layer
/// applies the underscore-separated prefix only to the Prometheus recorder so both
/// exporters produce idiomatic metric names from the same unprefixed base keys.
struct UnderscorePrefix<R> {
    prefix: SharedString,
    inner: R,
}

impl<R> UnderscorePrefix<R> {
    fn prefix_key(&self, key: &Key) -> Key {
        let base = key.name().replace('.', "_");
        let mut name = String::with_capacity(self.prefix.len() + 1 + base.len());
        name.push_str(self.prefix.as_ref());
        name.push('_');
        name.push_str(&base);
        Key::from_parts(name, key.labels())
    }

    fn prefix_key_name(&self, key_name: &KeyName) -> KeyName {
        let base = key_name.as_str().replace('.', "_");
        let mut name = String::with_capacity(self.prefix.len() + 1 + base.len());
        name.push_str(self.prefix.as_ref());
        name.push('_');
        name.push_str(&base);
        KeyName::from(name)
    }
}

impl<R: Recorder> Recorder for UnderscorePrefix<R> {
    fn describe_counter(&self, key: KeyName, unit: Option<Unit>, desc: SharedString) {
        self.inner
            .describe_counter(self.prefix_key_name(&key), unit, desc);
    }
    fn describe_gauge(&self, key: KeyName, unit: Option<Unit>, desc: SharedString) {
        self.inner
            .describe_gauge(self.prefix_key_name(&key), unit, desc);
    }
    fn describe_histogram(&self, key: KeyName, unit: Option<Unit>, desc: SharedString) {
        self.inner
            .describe_histogram(self.prefix_key_name(&key), unit, desc);
    }
    fn register_counter(&self, key: &Key, meta: &Metadata<'_>) -> Counter {
        self.inner.register_counter(&self.prefix_key(key), meta)
    }
    fn register_gauge(&self, key: &Key, meta: &Metadata<'_>) -> Gauge {
        self.inner.register_gauge(&self.prefix_key(key), meta)
    }
    fn register_histogram(&self, key: &Key, meta: &Metadata<'_>) -> Histogram {
        self.inner.register_histogram(&self.prefix_key(key), meta)
    }
}

struct UnderscorePrefixLayer(SharedString);

impl UnderscorePrefixLayer {
    fn new(prefix: &str) -> Self {
        Self(SharedString::from(prefix.to_owned()))
    }
}

impl<R> metrics_util::layers::Layer<R> for UnderscorePrefixLayer {
    type Output = UnderscorePrefix<R>;
    fn layer(&self, inner: R) -> Self::Output {
        UnderscorePrefix {
            prefix: self.0.clone(),
            inner,
        }
    }
}

// ============================================================================
// Init configuration (backend-agnostic, no serde dependency)
// ============================================================================

/// Configuration for metrics initialization.
///
/// Constructed by the server config layer and passed to [`init`].
pub struct MetricsInit {
    /// Whether to enable the Prometheus exporter.
    pub prometheus: bool,
    /// DogStatsD exporter settings. `None` means disabled.
    pub dogstatsd: Option<DogstatsdInit>,
    /// Global tags applied to all exporters.
    pub global_tags: Vec<(String, String)>,
}

/// DogStatsD exporter configuration.
pub struct DogstatsdInit {
    /// UDP address of the Datadog agent (e.g. `"127.0.0.1:8125"`).
    pub address: String,
    /// Optional metric name prefix (e.g. `"brr"`).
    pub prefix: Option<String>,
    /// Pod UID for DogStatsD origin detection over UDP. When set, every
    /// packet carries `dd.internal.entity_id:<value>`; the Datadog agent
    /// strips that tag and substitutes the corresponding pod metadata
    /// (`pod_name`, `kube_stateful_set`, ...). Without this, UDP packets
    /// from different pods that share a node collapse into a single host-
    /// tagged series. Source: pod's `metadata.uid` via the downward API
    /// (`DD_ENTITY_ID`). Tag is DogStatsD-only — Prometheus does not see it.
    /// See: <https://docs.datadoghq.com/developers/dogstatsd/?tab=kubernetes#origin-detection-over-udp>
    pub entity_id: Option<String>,
}

// ============================================================================
// Initialization
// ============================================================================

/// Global pre-resolved metric handles.
static METRICS: OnceLock<Metrics> = OnceLock::new();

/// Handles returned by [`init`].
pub struct MetricsHandles {
    /// Prometheus scrape handle (if Prometheus is enabled).
    pub prometheus: Option<PrometheusHandle>,
}

/// Install the global metrics recorder and pre-resolve all handles.
///
/// Returns [`MetricsHandles`] containing the Prometheus scrape handle. The
/// caller must arrange periodic calls to [`data_plane::publish`] (e.g. every
/// 5 seconds from a background task) to emit the per-worker aggregation, alongside
/// `PrometheusHandle::run_upkeep` when Prometheus is enabled.
///
/// # Panics
///
/// Panics if called more than once with any exporter enabled (the global
/// recorder can only be installed once).
pub fn init(config: &MetricsInit) -> MetricsHandles {
    let prom = config.prometheus;
    let dsd = config.dogstatsd.is_some();

    let handles = match (prom, dsd) {
        (false, false) => MetricsHandles { prometheus: None },
        (true, false) => MetricsHandles {
            prometheus: Some(install_prometheus(&config.global_tags)),
        },
        (false, true) => {
            install_dogstatsd(config.dogstatsd.as_ref().unwrap(), &config.global_tags);
            MetricsHandles { prometheus: None }
        }
        (true, true) => MetricsHandles {
            prometheus: Some(install_fanout(
                config.dogstatsd.as_ref().unwrap(),
                &config.global_tags,
            )),
        },
    };

    // Pre-resolve handles. If no recorder is installed the facade returns
    // no-op handles, which is exactly what we want when disabled.
    METRICS.set(Metrics::resolve()).ok();

    // Register every metric's `# HELP` now that the recorder is installed.
    // No-op (harmless) when no recorder is present.
    describe_all();

    handles
}

/// Register `# HELP` text for every BRR metric, across all domains.
///
/// This is the single description registry — the per-domain `describe()`
/// functions live with their definitions ([`storage`], [`download`], and the
/// aggregated [`data_plane`] metrics) and the connection/server family is registered
/// here next to the [`Metrics`] handles. Called from [`init`] after the
/// recorder installs.
fn describe_all() {
    use metrics::{describe_counter, describe_gauge};

    // Connection / server lifecycle (handles live in `Metrics`).
    describe_gauge!(
        "connection.active",
        "Active client connections per network thread (`thread` label); sum over threads for the pod total"
    );
    describe_counter!("connection.accepted", "Total client connections accepted");
    describe_counter!(
        "connection.rejected",
        "Client connections rejected at the max-connections limit"
    );
    describe_counter!(
        "connection.handoff",
        "Accepted connections handed to a less-loaded network thread by accept-time balancing"
    );
    describe_counter!(
        "connection.zerocopy_flushes",
        "Response flushes sent via io_uring zero-copy send (SEND_ZC)"
    );
    describe_counter!(
        "connection.zerocopy_flush_bytes",
        "Bytes sent via io_uring zero-copy send (SEND_ZC)"
    );
    describe_counter!(
        "connection.flushes",
        "Total response flushes (regular + zero-copy paths); connection.zerocopy_flushes is the SEND_ZC subset"
    );
    describe_counter!(
        "connection.read_cycles",
        "Socket read cycles carrying at least one command (one per client pipeline batch seen by the server)"
    );
    describe_counter!("connection.error", "Client connection errors by kind");
    describe_gauge!(
        "server.phase",
        "Current local server lifecycle phase for this process. One gauge series \
         is emitted per phase label; exactly one phase is 1 while the others are 0."
    );

    data_plane::describe();
    storage::describe();
    download::describe();
    stall::describe();
}

/// Get the global pre-resolved metric handles.
///
/// Safe to call before `init()` — returns no-op handles when no recorder
/// is installed.
pub fn get() -> &'static Metrics {
    METRICS.get_or_init(Metrics::resolve)
}

fn global_labels(tags: &[(String, String)]) -> Vec<Label> {
    tags.iter()
        .map(|(k, v)| Label::new(k.clone(), v.clone()))
        .collect()
}

fn prometheus_builder(tags: &[(String, String)]) -> metrics_exporter_prometheus::PrometheusBuilder {
    use metrics_exporter_prometheus::PrometheusBuilder;

    // The hot data-plane latencies arrive pre-summarised as gauges; the only
    // histograms this exporter sees are the low-rate control-plane ones, which
    // render as rolling summaries (no bucket configuration needed).
    let mut builder = PrometheusBuilder::new();
    for (k, v) in tags {
        builder = builder.add_global_label(k, v);
    }
    builder
}

fn install_prometheus(tags: &[(String, String)]) -> PrometheusHandle {
    use metrics_util::layers::Layer;

    let recorder = prometheus_builder(tags).build_recorder();
    let prom_handle = recorder.handle();
    let prefixed = UnderscorePrefixLayer::new("brr").layer(recorder);
    metrics::set_global_recorder(prefixed).expect("failed to install Prometheus recorder");
    prom_handle
}

fn build_dogstatsd(
    config: &DogstatsdInit,
    tags: &[(String, String)],
) -> metrics_exporter_dogstatsd::DogStatsDRecorder {
    use metrics_exporter_dogstatsd::DogStatsDBuilder;

    let mut labels = global_labels(tags);
    if let Some(entity_id) = &config.entity_id {
        labels.push(Label::new("dd.internal.entity_id", entity_id.clone()));
    }

    // The hot data-plane latencies arrive pre-summarised as gauges. The only
    // histograms this recorder sees are the low-rate control-plane ones,
    // shipped as the plain (agent-aggregated) histogram type, not the premium
    // distribution type, which is the exporter's default. Counters and gauges
    // aggregate client-side between the exporter's own flushes.
    let mut builder = DogStatsDBuilder::default()
        .with_remote_address(&config.address)
        .expect("valid DogStatsD address")
        .with_global_labels(labels)
        .send_histograms_as_distributions(false);

    if let Some(ref prefix) = config.prefix {
        builder = builder.set_global_prefix(prefix);
    }

    builder.build().expect("failed to build DogStatsD recorder")
}

fn install_dogstatsd(config: &DogstatsdInit, tags: &[(String, String)]) {
    let recorder = build_dogstatsd(config, tags);
    metrics::set_global_recorder(recorder).expect("failed to install DogStatsD recorder");
}

fn install_fanout(dsd_config: &DogstatsdInit, tags: &[(String, String)]) -> PrometheusHandle {
    use metrics_util::layers::{FanoutBuilder, Layer};

    let prom_recorder = prometheus_builder(tags).build_recorder();
    let prom_handle = prom_recorder.handle();
    let prefixed_prom = UnderscorePrefixLayer::new("brr").layer(prom_recorder);

    let dsd_recorder = build_dogstatsd(dsd_config, tags);

    let fanout = FanoutBuilder::default()
        .add_recorder(prefixed_prom)
        .add_recorder(dsd_recorder)
        .build();

    metrics::set_global_recorder(fanout).expect("failed to install fanout recorder");

    prom_handle
}

// ============================================================================
// Enum-indexed metric labels
// ============================================================================

/// Define a `#[repr(u8)]` enum where each variant carries its metric label.
///
/// Generates `COUNT`, `LABELS`, and `as_str()` automatically so adding a
/// variant is a single line — the label can never drift out of sync.
macro_rules! metric_enum {
    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident {
            $( $(#[$vmeta:meta])* $variant:ident => $label:literal ),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        #[repr(u8)]
        $vis enum $name { $( $(#[$vmeta])* $variant ),+ }

        impl $name {
            /// Number of variants (and array length for pre-resolved handles).
            pub const COUNT: usize = [$($label),+].len();

            /// Prometheus label value for each variant, in declaration order.
            pub(crate) const LABELS: [&str; Self::COUNT] = [$($label),+];

            /// The metric label value for this variant.
            #[inline]
            pub fn as_str(self) -> &'static str {
                Self::LABELS[self as usize]
            }
        }
    };
}
// Crate-internal path export so the per-domain catalog modules can define their
// label enums with `use crate::metric_enum;` (the macro itself is not public).
pub(crate) use metric_enum;

// ============================================================================
// Pre-resolved metric handles
// ============================================================================

/// All metric handles, pre-resolved at init time.
///
/// Recording is a single atomic operation per call (~5-10 ns). Command
/// histograms and error counters are stored as fixed-size arrays indexed
/// by [`CmdKind`] and [`ConnectionErrorKind`], so dispatch is a single
/// array index with no branching.
pub struct Metrics {
    // -- Connection ----------------------------------------------------------
    /// Total client connections accepted since startup.
    pub connections_total: Counter,

    /// Connections rejected because `max_connections` was reached.
    pub connections_rejected: Counter,

    /// Accepted connections handed to a different, less-loaded network thread
    /// by accept-time balancing. Over `connection.accepted` it gives the share
    /// of connections the kernel's reuseport hash placed on a thread that was
    /// not the least loaded.
    pub connection_handoffs: Counter,

    /// Response flushes sent via io_uring zero-copy send (`SEND_ZC`). Counts
    /// flushes that crossed the zero-copy threshold; 0 means the zero-copy path
    /// never engaged.
    pub connection_zerocopy_flushes: Counter,

    /// Bytes sent via io_uring zero-copy send (`SEND_ZC`). Divided by
    /// `connection.zerocopy_flushes` it gives the average zero-copy flush size.
    pub connection_zerocopy_flush_bytes: Counter,

    /// Total response flushes — every socket write on the connection path, both
    /// the regular vectored write and the zero-copy path.
    /// `connection.zerocopy_flushes` is the subset that took `SEND_ZC`.
    pub connection_flushes: Counter,

    /// Socket read cycles that carried at least one command — one per client
    /// pipeline batch as the server saw it. `connection.flushes` divided by this
    /// is the average number of flushes per pipeline.
    pub connection_read_cycles: Counter,

    /// Per-kind error counters, indexed by [`ConnectionErrorKind`].
    connection_errors: [Counter; ConnectionErrorKind::COUNT],

    /// One gauge member per local server lifecycle phase.
    server_phase: [Gauge; ServerPhaseKind::COUNT],
}

impl Metrics {
    /// Pre-resolve all metric handles from the installed recorder.
    fn resolve() -> Self {
        Self {
            connections_total: metrics::counter!("connection.accepted"),
            connections_rejected: metrics::counter!("connection.rejected"),
            connection_handoffs: metrics::counter!("connection.handoff"),
            connection_zerocopy_flushes: metrics::counter!("connection.zerocopy_flushes"),
            connection_zerocopy_flush_bytes: metrics::counter!("connection.zerocopy_flush_bytes"),
            connection_flushes: metrics::counter!("connection.flushes"),
            connection_read_cycles: metrics::counter!("connection.read_cycles"),

            connection_errors: std::array::from_fn(|i| {
                metrics::counter!(
                    "connection.error",
                    "kind" => ConnectionErrorKind::LABELS[i]
                )
            }),

            server_phase: std::array::from_fn(
                |i| metrics::gauge!("server.phase", "phase" => ServerPhaseKind::LABELS[i]),
            ),
        }
    }

    /// Get the pre-resolved counter for a connection error kind.
    #[inline]
    pub fn connection_error(&self, kind: ConnectionErrorKind) -> &Counter {
        &self.connection_errors[kind as usize]
    }

    /// Publish the current local server lifecycle phase as a one-hot gauge
    /// family so each exporter gets a readable `phase=` label.
    #[inline]
    pub fn set_server_phase(&self, phase: ServerPhaseKind) {
        for i in 0..ServerPhaseKind::COUNT {
            self.server_phase[i].set((i == phase as usize) as u8 as f64);
        }
    }
}

/// Resolve the `connection.active` gauge for one network thread.
///
/// The gauge carries a `thread` label (the reactor index, `0..n`) so the
/// per-thread spread of long-lived connections is visible: the kernel's
/// `SO_REUSEPORT` hash is the only placement decision and it never
/// rebalances, so a skewed deal persists until clients reconnect. Sum over
/// the label for the pod total. The thread count is a runtime setting, so the
/// handle is resolved once per thread at startup rather than pre-resolved in
/// [`Metrics`]; each accepted connection then holds it through a
/// [`GaugeGuard`].
pub fn connection_active_gauge(thread_id: usize) -> Gauge {
    metrics::gauge!("connection.active", "thread" => thread_id.to_string())
}

// ============================================================================
// Drop guards
// ============================================================================

/// RAII guard that increments a gauge on creation and decrements on drop.
///
/// Use for tracking active connections:
/// ```ignore
/// let gauge = brr_metrics::connection_active_gauge(thread_id);
/// let _conn = GaugeGuard::new(gauge.clone());
/// // gauge decrements when `_conn` is dropped
/// ```
pub struct GaugeGuard {
    gauge: Gauge,
}

impl GaugeGuard {
    /// Increment `gauge` now and own the handle until drop. Takes the handle by
    /// value so a caller that already holds a clone for the guard pays no
    /// second one.
    pub fn new(gauge: Gauge) -> Self {
        gauge.increment(1.0);
        Self { gauge }
    }
}

impl Drop for GaugeGuard {
    fn drop(&mut self) {
        self.gauge.decrement(1.0);
    }
}

#[cfg(test)]
mod testutil;

#[cfg(test)]
mod tests;
