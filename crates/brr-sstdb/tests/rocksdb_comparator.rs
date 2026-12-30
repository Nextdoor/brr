//! A file sorted by a custom comparator, which RocksDB and brr treat
//! differently on purpose. It belongs with `rocksdb_differences.rs`, and both
//! engines get the same file here too.
//!
//! The test has its own binary because the rocksdb crate never frees a
//! comparator made by `Options::set_comparator`, and LeakSanitizer reports
//! that. Leak detection is turned off below, for this binary only.

use std::ffi::{c_char, CStr};
use std::path::PathBuf;
use std::sync::Arc;

use brr_sstdb::{EntrySizeLimits, Error, ReadOnlySstStore, StoreHandle};
use brr_testutil::sst::SstBuilder;
use rocksdb::{IngestExternalFileOptions, IteratorMode, Options, DB};

/// AddressSanitizer reads its default options from this function when the
/// binary defines it. Only the leak check is off, so every other memory error
/// in this binary is still reported. A suppression for the one allocation is
/// not possible: the CI job has no symbolizer, so a rule cannot name the
/// function that leaks.
// The lint is wrong here: the sanitizer runtime looks this symbol up by name,
// and nothing else in the binary defines it.
#[allow(unsafe_code)]
#[no_mangle]
pub extern "C" fn __asan_default_options() -> *const c_char {
    const OPTIONS: &CStr = c"detect_leaks=0";
    OPTIONS.as_ptr()
}

/// RocksDB serves any key order its comparator defines. brr compares bytes, so
/// it rejects a file sorted another way.
#[test]
fn custom_comparator_is_used_by_rocksdb_and_rejected_by_brr() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::default();
        opts.set_comparator("reverse", Box::new(|a: &[u8], b: &[u8]| b.cmp(a)));
        let path: PathBuf = dir.path().join("reverse.sst");
        let mut builder = SstBuilder::new(&path, &opts).unwrap();
        builder.put(b"b", b"2").unwrap();
        builder.put(b"a", b"1").unwrap();
        builder.finish().unwrap();

        opts.create_if_missing(true);
        let db = DB::open(&opts, dir.path().join("oracle")).unwrap();
        db.ingest_external_file_opts(&IngestExternalFileOptions::default(), vec![&path])
            .unwrap();
        let rocksdb_entries: Vec<(Vec<u8>, Vec<u8>)> = db
            .iterator(IteratorMode::Start)
            .map(|item| {
                let (key, value) = item.unwrap();
                (key.to_vec(), value.to_vec())
            })
            .collect();
        let reversed = [
            (b"b".to_vec(), b"2".to_vec()),
            (b"a".to_vec(), b"1".to_vec()),
        ];
        assert_eq!(rocksdb_entries, reversed);

        let limits = EntrySizeLimits::default();
        let opened = match ReadOnlySstStore::open(&[path], false, true, false, true, limits).await {
            Ok(store) => StoreHandle::open(Arc::new(store)).await,
            Err(err) => Err(err),
        };
        match opened.err() {
            Some(Error::Format(message)) => {
                assert!(message.contains("comparator"), "{message}");
            }
            other => panic!("expected a format error, got {other:?}"),
        }
    });
}
