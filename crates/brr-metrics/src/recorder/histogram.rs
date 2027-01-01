//! Fixed-bucket histogram primitives for the per-worker aggregation.
//!
//! The [`aggregator`](super::aggregator) reduces a histogram to bucket counts
//! summarised into a downstream gauge family (`<name>.p50` … `.p99`, `.avg`,
//! `.max`) on flush. The bucket layout and [`GaugeFamily`] live here, plus the
//! [`LocalHistogram`] / [`SharedHistogram`] halves the catalog domains compose.

use std::sync::atomic::{AtomicU64, Ordering};

use metrics::{describe_gauge, Gauge};

// ── Bucket layout + quantile maths ──────────────────────────────────────────

/// Quantiles emitted per histogram, with their gauge-name suffixes.
pub(crate) const QUANTILES: [(f64, &str); 5] = [
    (0.5, "p50"),
    (0.9, "p90"),
    (0.95, "p95"),
    (0.99, "p99"),
    (0.999, "p999"),
];

/// Sub-buckets per binade. 64 bounds the relative quantile error to ~0.8% while
/// keeping bucket selection to a shift + clamp (no `ln` on the hot path).
const SUB_BUCKET_BITS: u32 = 6;
const MANTISSA_BITS: u32 = 52;

/// Right-shift leaving the exponent + top [`SUB_BUCKET_BITS`] of the mantissa;
/// for a positive `f64` those high bits are monotonic in the value, so they form
/// a ready-made logarithmic bucket key.
const KEY_SHIFT: u32 = MANTISSA_BITS - SUB_BUCKET_BITS;

/// Bucketed value range; outside saturates into the edge buckets. Spans the
/// smallest latencies (sub-µs, in seconds) to the largest sizes (bytes).
const MIN_VALUE: f64 = 1.0e-9;
const MAX_VALUE: f64 = 4_294_967_296.0; // 2^32

const fn value_key(value: f64) -> u64 {
    value.to_bits() >> KEY_SHIFT
}

const KEY_MIN: u64 = value_key(MIN_VALUE);
const KEY_MAX: u64 = value_key(MAX_VALUE);

/// Bucket count spanning [`MIN_VALUE`, `MAX_VALUE`] (~4k → ~32 KiB of `AtomicU64`).
pub(crate) const NUM_BUCKETS: usize = (KEY_MAX - KEY_MIN + 1) as usize;

/// Bucket index for an observation; non-positive/NaN → bucket 0, out-of-range
/// saturates at the edges.
#[inline]
pub(crate) fn bucket_index(value: f64) -> usize {
    if value <= 0.0 || value.is_nan() {
        return 0;
    }
    let key = (value.to_bits() >> KEY_SHIFT).clamp(KEY_MIN, KEY_MAX);
    (key - KEY_MIN) as usize
}

/// Representative value for a bucket — its float-range midpoint (halves the
/// worst-case quantile error vs. an edge).
pub(crate) fn bucket_representative(index: usize) -> f64 {
    let key = KEY_MIN + index as u64;
    f64::from_bits((key << KEY_SHIFT) | (1u64 << (KEY_SHIFT - 1)))
}

/// Quantile `q` (0..=1) reconstructed from merged bucket counts: the bucket where
/// the cumulative count first reaches rank `ceil(q * total)`. `None` if empty.
pub(crate) fn quantile_from_counts(counts: &[u64], total: u64, q: f64) -> Option<f64> {
    if total == 0 {
        return None;
    }
    let target = ((q * total as f64).ceil() as u64).clamp(1, total);
    let mut cumulative = 0u64;
    for (index, &count) in counts.iter().enumerate() {
        if count == 0 {
            continue;
        }
        cumulative += count;
        if cumulative >= target {
            return Some(bucket_representative(index));
        }
    }
    None
}

// ── Gauge family: the shared histogram → downstream-gauge output ─────────────

/// The downstream gauges a histogram is summarised into on flush: one per
/// [`QUANTILES`] entry plus `.avg` and `.max`. Used by both strategies — they
/// differ only in how the handles resolve (facade `gauge!` vs a downstream
/// [`Recorder`](metrics::Recorder)), which the `make` closure abstracts.
pub(crate) struct GaugeFamily {
    quantiles: [(f64, Gauge); QUANTILES.len()],
    avg: Gauge,
    max: Gauge,
}

impl GaugeFamily {
    /// `make(suffix)` returns the gauge for `<base>.<suffix>` with the family's
    /// labels already applied by the caller.
    pub(crate) fn resolve(make: impl Fn(&str) -> Gauge) -> Self {
        Self {
            quantiles: QUANTILES.map(|(q, suffix)| (q, make(suffix))),
            avg: make("avg"),
            max: make("max"),
        }
    }

    /// Set the family from merged bucket counts (quantiles, mean, and max all
    /// reconstructed from bucket representatives). No-op when empty, so an idle
    /// metric keeps its last value rather than reporting a misleading zero.
    pub(crate) fn publish(&self, counts: &[u64], total: u64) {
        if total == 0 {
            return;
        }
        for (q, gauge) in &self.quantiles {
            if let Some(value) = quantile_from_counts(counts, total, *q) {
                gauge.set(value);
            }
        }
        let mut weighted_sum = 0.0_f64;
        let mut max = 0.0_f64;
        for (index, &count) in counts.iter().enumerate() {
            if count == 0 {
                continue;
            }
            let representative = bucket_representative(index);
            weighted_sum += representative * count as f64;
            max = representative;
        }
        self.avg.set(weighted_sum / total as f64);
        self.max.set(max);
    }
}

/// Register `# HELP` for a gauge family's members (`<base>.p50` … `.avg`, `.max`).
pub(crate) fn describe_family(base: &str, desc: &'static str) {
    for suffix in QUANTILES.iter().map(|(_, s)| *s).chain(["avg", "max"]) {
        describe_gauge!(format!("{base}.{suffix}"), desc);
    }
}

// ── Aggregator building blocks: plain-local + atomic-shared halves ───────────
//
// A worker records into the plain `LocalHistogram` (no atomics) and merges it
// into the `SharedHistogram` on its own thread; the flush publishes the shared
// half. Each catalog domain composes these instead of hand-rolling the arrays.

/// One worker thread's plain bucket counts for a single histogram.
pub(crate) struct LocalHistogram {
    buckets: [u64; NUM_BUCKETS],
}

impl LocalHistogram {
    pub(crate) const EMPTY: Self = Self {
        buckets: [0; NUM_BUCKETS],
    };

    /// Record one observation — a plain, non-atomic bucket increment.
    #[inline]
    pub(crate) fn record(&mut self, value: f64) {
        self.buckets[bucket_index(value)] += 1;
    }

    /// Merge this thread's counts into the shared mirror (additive), zeroing the
    /// local. Runs on the owning thread.
    pub(crate) fn merge_into(&mut self, shared: &SharedHistogram) {
        for (i, slot) in self.buckets.iter_mut().enumerate() {
            if *slot > 0 {
                shared.buckets[i].fetch_add(*slot, Ordering::Relaxed);
                *slot = 0;
            }
        }
    }
}

/// The shared atomic mirror + gauge output for one histogram. Workers merge their
/// locals in; the flush task publishes it.
pub(crate) struct SharedHistogram {
    buckets: Box<[AtomicU64]>,
    out: GaugeFamily,
}

impl SharedHistogram {
    /// `make(suffix)` resolves `<base>.<suffix>` with the histogram's labels (see
    /// [`GaugeFamily::resolve`]).
    pub(crate) fn new(make: impl Fn(&str) -> Gauge) -> Self {
        Self {
            buckets: (0..NUM_BUCKETS).map(|_| AtomicU64::new(0)).collect(),
            out: GaugeFamily::resolve(make),
        }
    }

    /// Drain the interval's counts (swap-to-zero) and publish the gauge family.
    pub(crate) fn publish(&self) {
        let mut merged = vec![0u64; NUM_BUCKETS];
        let mut total = 0u64;
        for (i, slot) in self.buckets.iter().enumerate() {
            let count = slot.swap(0, Ordering::Relaxed);
            if count > 0 {
                merged[i] = count;
                total += count;
            }
        }
        self.out.publish(&merged, total);
    }

    #[cfg(test)]
    pub(crate) fn snapshot_total(&self) -> u64 {
        self.buckets.iter().map(|b| b.load(Ordering::Relaxed)).sum()
    }
}

#[cfg(test)]
mod tests;
