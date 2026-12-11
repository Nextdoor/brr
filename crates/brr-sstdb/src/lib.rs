//! Multi-file SST storage layer over complete snapshots (**experimental**).
//!
//! > This crate is experimental and not yet used in production.
//!
//! Builds on `brr-sstfile` (single-file SSTable reader) to provide a
//! read-only store over one complete snapshot of SSTables. A flat
//! `SharedIndex` across all files enables single `partition_point`
//! lookups with block-level deduplication for multi-get.

mod handle;
mod index;
pub(crate) mod sst_cache;
mod store;

pub use brr_sstfile::{EntrySizeLimits, Error, Result};
pub use handle::{EngineScanCursor, PositionedScanResult, StoreHandle, TokioStoreHandle};
pub use sst_cache::SstCache;
pub use store::{FileBounds, MemoryUsage, ReadOnlySstStore, SampledKey};
