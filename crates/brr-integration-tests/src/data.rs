//! Deterministic test data generation via `brr-testgen`.

use std::path::{Path, PathBuf};

use anyhow::Context;
use brr_testgen::TestDataConfig;

/// One expected key/value pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub key: String,
    pub value: Vec<u8>,
}

/// Generated data files plus the expected key/value pairs, sorted by key.
#[derive(Debug, Clone)]
pub struct TestData {
    pub data_dir: PathBuf,
    pub keyspace: String,
    pub keys: Vec<Entry>,
}

impl TestData {
    /// Expected value for `key`, if this dataset contains it.
    pub fn value(&self, key: &str) -> Option<&[u8]> {
        self.keys
            .binary_search_by(|e| e.key.as_str().cmp(key))
            .ok()
            .map(|i| self.keys[i].value.as_slice())
    }
}

/// Knobs for [`generate`]; defaults match the suite's usual dataset.
#[derive(Debug, Clone)]
pub struct GenOpts {
    pub num_keys: u64,
    pub num_slot_groups: u32,
    pub seed: u64,
    pub version: String,
}

impl Default for GenOpts {
    fn default() -> Self {
        Self {
            num_keys: 50,
            num_slot_groups: 8,
            seed: 42,
            version: "v1".to_string(),
        }
    }
}

/// Write a keyspace (SSTs + manifest) into `data_dir`.
///
/// Several keyspaces and several versions of one keyspace can share a
/// `data_dir`; the whole directory is what gets synced to S3.
pub fn generate(data_dir: &Path, keyspace: &str, opts: &GenOpts) -> anyhow::Result<TestData> {
    std::fs::create_dir_all(data_dir)?;
    let config = TestDataConfig {
        keyspace: keyspace.to_string(),
        num_keys: opts.num_keys,
        num_slot_groups: opts.num_slot_groups,
        version: opts.version.clone(),
        seed: opts.seed,
        ..TestDataConfig::default()
    };
    let generated = brr_testgen::generate_test_data(data_dir, &config)
        .with_context(|| format!("brr-testgen failed for keyspace {keyspace}"))?;
    let keys = generated
        .expected_data
        .into_iter()
        .map(|(key, value)| Entry { key, value })
        .collect();
    Ok(TestData {
        data_dir: data_dir.to_path_buf(),
        keyspace: keyspace.to_string(),
        keys,
    })
}
