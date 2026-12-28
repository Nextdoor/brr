//! Test utilities for BRR.
//!
//! This crate provides utilities for testing BRR components:
//! - Test data generators
//! - Sample SST file creation
//! - Integration test helpers

pub mod docker;
pub mod sst;
pub mod uring;

pub use sst::SstBuilder;
