//! BRR server library.
//!
//! A read-only Valkey-compatible server backed by `SST`.

pub mod config;
pub mod http_status;
pub mod in_place;
pub mod pid_lock;
#[cfg(feature = "profiling")]
pub mod pprof_analysis;
#[cfg(feature = "profiling")]
pub mod profiling;
pub mod resp_protocol_server;
pub mod self_identity;
pub mod server_phase;
pub mod startup;
pub mod threading;
pub mod topology;
