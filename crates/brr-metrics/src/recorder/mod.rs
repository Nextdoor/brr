//! The recording substrate beneath the `metrics` facade — generic and
//! BRR-agnostic.
//!
//! - `aggregator` — the per-worker, single-writer, non-atomic accumulator
//!   primitive, merged on its owning thread, for the hot data-plane metrics
//!   where even one atomic per record is too much. Crate-internal: an
//!   implementation detail of the data-plane catalog, not the public surface.
//! - `histogram` — the fixed bucket layout and the histogram → gauge-family
//!   summarisation the aggregator publishes through, so latency quantiles are
//!   exported as plain gauges rather than histogram/distribution types.
//!
//! Everything else records straight through the facade to the downstream
//! exporters: those paths are control-plane rate (per connection, per
//! download, per keyspace update), where the exporters' own client-side
//! aggregation is plenty.
//!
//! Nothing here knows about a specific BRR metric; the `catalog` modules define
//! *which* metrics exist and *which* of them use the aggregator path.

pub(crate) mod aggregator;
pub(crate) mod histogram;
