//! SST file generation utilities.

use rocksdb::{Options, SstFileWriter};
use std::path::{Path, PathBuf};

/// Builder for creating SST files for testing.
pub struct SstBuilder<'a> {
    writer: SstFileWriter<'a>,
    path: PathBuf,
}

impl<'a> SstBuilder<'a> {
    /// Creates a new SST builder that will write to the given path.
    pub fn new<P: AsRef<Path>>(path: P, opts: &'a Options) -> Result<Self, rocksdb::Error> {
        let writer = SstFileWriter::create(opts);
        let path = path.as_ref().to_path_buf();
        writer.open(&path)?;
        Ok(Self { writer, path })
    }

    /// Adds a key-value pair. Keys must be added in sorted order.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), rocksdb::Error> {
        self.writer.put(key, value)
    }

    /// Adds a delete tombstone. Keys must be added in sorted order.
    pub fn delete(&mut self, key: &[u8]) -> Result<(), rocksdb::Error> {
        self.writer.delete(key)
    }

    /// Finishes writing and returns the path to the SST file.
    pub fn finish(mut self) -> Result<PathBuf, rocksdb::Error> {
        self.writer.finish()?;
        Ok(self.path)
    }
}

/// Creates a simple SST file with the given key-value pairs.
///
/// Keys are automatically sorted before writing.
pub fn create_sst_file<P: AsRef<Path>>(
    path: P,
    mut entries: Vec<(Vec<u8>, Vec<u8>)>,
) -> Result<PathBuf, rocksdb::Error> {
    // Sort entries by key
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    let opts = Options::default();
    let mut builder = SstBuilder::new(path, &opts)?;
    for (key, value) in entries {
        builder.put(&key, &value)?;
    }
    builder.finish()
}

#[cfg(test)]
mod tests;
