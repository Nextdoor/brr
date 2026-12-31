//! Files that RocksDB and brr treat differently on purpose.
//!
//! `compatibility.rs` and `proptest_differential.rs` check that both engines
//! agree. Each test here gives both engines the same file and checks both
//! sides, so it fails when brr starts to accept what it must reject, and also
//! when RocksDB changes and the difference no longer exists. Two tests cover
//! close relatives of a rejected file that both engines must read alike.
//!
//! Differences in how a single file is parsed, such as unsupported filters and
//! index types, are checked in `brr-sstfile`'s `tests/rejection.rs`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use brr_sstdb::{EngineScanCursor, EntrySizeLimits, Error, ReadOnlySstStore, StoreHandle};
use brr_testutil::sst::SstBuilder;
use rocksdb::{BlockBasedOptions, IngestExternalFileOptions, IteratorMode, Options, DB};

type Entries = Vec<(Vec<u8>, Vec<u8>)>;

fn entries(expected: &[(&[u8], &[u8])]) -> Entries {
    expected
        .iter()
        .map(|(key, value)| (key.to_vec(), value.to_vec()))
        .collect()
}

fn write_puts(path: &Path, opts: &Options, puts: &[(&[u8], &[u8])]) {
    let mut builder = SstBuilder::new(path, opts).unwrap();
    for (key, value) in puts {
        builder.put(key, value).unwrap();
    }
    builder.finish().unwrap();
}

/// Ingest `paths` in order into a new database, so later files are newer.
fn ingest(dir: &Path, opts: &mut Options, paths: &[PathBuf]) -> DB {
    opts.create_if_missing(true);
    let db = DB::open(opts, dir.join("oracle")).unwrap();
    for path in paths {
        db.ingest_external_file_opts(&IngestExternalFileOptions::default(), vec![path])
            .unwrap();
    }
    db
}

/// Flush `db` and return its only SST.
fn flush_to_single_sst(db: &DB) -> PathBuf {
    db.flush().unwrap();
    let files = db.live_files().unwrap();
    assert_eq!(files.len(), 1, "expected one flushed SST");
    db.path().join(files[0].name.trim_start_matches('/'))
}

fn rocksdb_entries(db: &DB) -> Entries {
    db.iterator(IteratorMode::Start)
        .map(|item| {
            let (key, value) = item.unwrap();
            (key.to_vec(), value.to_vec())
        })
        .collect()
}

async fn open_with_limits(
    paths: &[PathBuf],
    size_limits: EntrySizeLimits,
) -> brr_sstdb::Result<StoreHandle> {
    let store = ReadOnlySstStore::open(paths, false, true, false, true, size_limits).await?;
    StoreHandle::open(Arc::new(store)).await
}

async fn open(paths: &[PathBuf]) -> brr_sstdb::Result<StoreHandle> {
    open_with_limits(paths, EntrySizeLimits::default()).await
}

/// The message of the format error that opening `paths` must fail with.
async fn open_format_error(paths: &[PathBuf]) -> String {
    match open(paths).await.err() {
        Some(Error::Format(message)) => message,
        other => panic!("expected a format error, got {other:?}"),
    }
}

async fn brr_entries(handle: &StoreHandle) -> Entries {
    let entries = handle.scan(b"", &[0xff], usize::MAX).await.unwrap();
    entries
        .into_iter()
        .map(|(key, value)| (key, value.to_vec()))
        .collect()
}

/// Every read that has to decode `key` fails with an error `matches` accepts.
async fn assert_reads_fail(handle: &StoreHandle, key: &[u8], matches: fn(&Error) -> bool) {
    for (op, err) in [
        ("get", handle.get(key).await.err()),
        ("exists", handle.exists(key).await.err()),
        ("multi_get", handle.multi_get(&[key]).await.err()),
        ("scan", handle.scan(b"", &[0xff], usize::MAX).await.err()),
        (
            "scan_positioned",
            handle
                .scan_positioned(EngineScanCursor::START, 100)
                .await
                .err(),
        ),
    ] {
        assert!(err.as_ref().is_some_and(matches), "{op}: {err:?}");
    }
}

/// RocksDB applies a tombstone to the files below. A snapshot has nothing
/// below, so brr rejects the file.
#[test]
fn point_tombstone_is_applied_by_rocksdb_and_rejected_by_brr() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let opts = Options::default();
        let old = dir.path().join("old.sst");
        write_puts(&old, &opts, &[(b"b", b"old")]);
        let new = dir.path().join("new.sst");
        let mut builder = SstBuilder::new(&new, &opts).unwrap();
        builder.put(b"a", b"1").unwrap();
        builder.delete(b"b").unwrap();
        builder.put(b"c", b"3").unwrap();
        builder.finish().unwrap();

        let db = ingest(
            dir.path(),
            &mut Options::default(),
            &[old.clone(), new.clone()],
        );
        assert_eq!(rocksdb_entries(&db), entries(&[(b"a", b"1"), (b"c", b"3")]));

        let message = open_format_error(std::slice::from_ref(&new)).await;
        assert_eq!(
            message,
            format!("snapshot SST file contains tombstones: {}", new.display())
        );
        // Only the file with the tombstone is at fault.
        assert_eq!(
            brr_entries(&open(&[old]).await.unwrap()).await,
            entries(&[(b"b", b"old")])
        );
    });
}

/// A tombstone that the file's properties do not count gets past open. Both
/// engines then treat the key as absent.
#[test]
fn uncounted_tombstone_hides_its_key_in_both_engines() {
    brr_testutil::uring::start(async {
        const DELETION: u8 = 0x0;
        const SINGLE_DELETION: u8 = 0x7;
        for tombstone in [DELETION, SINGLE_DELETION] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("uncounted.sst");
            let mut opts = Options::default();
            let mut block_opts = BlockBasedOptions::default();
            block_opts.set_checksum_type(rocksdb::ChecksumType::NoChecksum);
            opts.set_block_based_table_factory(&block_opts);
            opts.set_compression_type(rocksdb::DBCompressionType::None);
            write_puts(&path, &opts, &[(b"a", b"1"), (b"b", b"2"), (b"c", b"3")]);

            // An internal key ends in its type (1 for a value) and sequence
            // number (0 here).
            let mut file = std::fs::read(&path).unwrap();
            let stored_key = b"b\x01\0\0\0\0\0\0\0";
            let found: Vec<usize> = (0..file.len())
                .filter(|&at| file[at..].starts_with(stored_key))
                .collect();
            assert_eq!(found.len(), 1);
            file[found[0] + 1] = tombstone;
            std::fs::write(&path, file).unwrap();

            let db = ingest(dir.path(), &mut opts, std::slice::from_ref(&path));
            let expected = entries(&[(b"a", b"1"), (b"c", b"3")]);
            assert_eq!(db.get(b"b").unwrap(), None);
            assert_eq!(rocksdb_entries(&db), expected);

            let handle = open(&[path]).await.unwrap();
            assert_eq!(handle.get(b"b").await.unwrap(), None);
            assert!(!handle.exists(b"b").await.unwrap());
            assert_eq!(handle.multi_get(&[b"b"]).await.unwrap(), [None]);
            assert_eq!(brr_entries(&handle).await, expected);
        }
    });
}

/// RocksDB hides the keys a range deletion covers. brr cannot, so it rejects
/// the file.
#[test]
fn range_deletion_is_applied_by_rocksdb_and_rejected_by_brr() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        let db = DB::open(&opts, dir.path().join("db")).unwrap();
        for key in [b"a", b"b", b"c"] {
            db.put(key, b"v").unwrap();
        }
        let mut batch = rocksdb::WriteBatch::default();
        batch.delete_range(b"b", b"c");
        db.write(batch).unwrap();
        let path = flush_to_single_sst(&db);

        assert_eq!(rocksdb_entries(&db), entries(&[(b"a", b"v"), (b"c", b"v")]));
        let err = open(&[path]).await.err();
        assert!(
            matches!(err, Some(Error::RangeDeletionsNotSupported)),
            "{err:?}"
        );
    });
}

/// RocksDB combines merge operands. brr has no merge operator, so reading one
/// fails, and the other keys of the file stay readable.
#[test]
fn merge_operand_is_combined_by_rocksdb_and_fails_reads_in_brr() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("merge.sst");
        // One entry per block, so the operand is alone in the middle block.
        let mut block_opts = BlockBasedOptions::default();
        block_opts.set_block_size(1);
        let mut writer_opts = Options::default();
        writer_opts.set_block_based_table_factory(&block_opts);
        let mut writer = rocksdb::SstFileWriter::create(&writer_opts);
        writer.open(&path).unwrap();
        writer.put(b"a", b"1").unwrap();
        writer.merge(b"b", b"operand").unwrap();
        writer.put(b"c", b"3").unwrap();
        writer.finish().unwrap();

        let mut opts = Options::default();
        opts.set_merge_operator_associative("concat", |_, existing, operands| {
            let mut merged = existing.unwrap_or_default().to_vec();
            operands
                .iter()
                .for_each(|operand| merged.extend_from_slice(operand));
            Some(merged)
        });
        let db = ingest(dir.path(), &mut opts, std::slice::from_ref(&path));
        assert_eq!(
            rocksdb_entries(&db),
            entries(&[(b"a", b"1"), (b"b", b"operand"), (b"c", b"3")])
        );

        let handle = open(&[path]).await.unwrap();
        assert_reads_fail(&handle, b"b", |err| {
            matches!(err, Error::UnsupportedEntryType(0x02))
        })
        .await;
        assert_eq!(handle.get(b"a").await.unwrap().as_deref(), Some(&b"1"[..]));
        assert_eq!(handle.get(b"c").await.unwrap().as_deref(), Some(&b"3"[..]));
        assert_eq!(handle.store().num_blocks(), 3, "one block per entry");
        // A batch fails as a whole, whether the operand's block comes before
        // or after the blocks that can be read.
        let batches: [&[&[u8]]; 3] = [&[b"a", b"b"], &[b"b", b"c"], &[b"a", b"b", b"c"]];
        for batch in batches {
            let err = handle.multi_get(batch).await.err();
            assert!(
                matches!(err, Some(Error::UnsupportedEntryType(0x02))),
                "{batch:?}: {err:?}"
            );
        }
    });
}

/// RocksDB follows a blob reference to the blob file. brr gets only the SST, so
/// reading the reference fails instead of returning it as the value.
#[test]
fn blob_reference_is_followed_by_rocksdb_and_fails_reads_in_brr() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.set_enable_blob_files(true);
        opts.set_min_blob_size(10);
        let db = DB::open(&opts, dir.path().join("db")).unwrap();
        db.put(b"inline", b"small").unwrap();
        db.put(b"other", b"a value in a blob file").unwrap();
        let path = flush_to_single_sst(&db);

        assert_eq!(
            db.get(b"other").unwrap().as_deref(),
            Some(&b"a value in a blob file"[..])
        );
        let handle = open(&[path]).await.unwrap();
        assert_reads_fail(&handle, b"other", |err| {
            matches!(err, Error::UnsupportedEntryType(0x11))
        })
        .await;
        assert_eq!(
            handle.get(b"inline").await.unwrap().as_deref(),
            Some(&b"small"[..])
        );
    });
}

/// RocksDB lets the newer of two overlapping files win. brr has no file order
/// to decide by, so it rejects them, even when they share only one key.
#[test]
fn overlapping_files_are_layered_by_rocksdb_and_rejected_by_brr() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let opts = Options::default();
        let left = dir.path().join("left.sst");
        write_puts(&left, &opts, &[(b"a", b"left"), (b"m", b"left")]);
        let right = dir.path().join("right.sst");
        write_puts(&right, &opts, &[(b"m", b"right"), (b"z", b"right")]);
        let next = dir.path().join("next.sst");
        write_puts(&next, &opts, &[(b"m\0", b"next"), (b"z", b"next")]);

        let db = ingest(
            dir.path(),
            &mut Options::default(),
            &[left.clone(), right.clone()],
        );
        assert_eq!(
            rocksdb_entries(&db),
            entries(&[(b"a", b"left"), (b"m", b"right"), (b"z", b"right")])
        );

        for paths in [[left.clone(), right.clone()], [right, left.clone()]] {
            let message = open_format_error(&paths).await;
            assert!(
                message.starts_with("overlapping SST files in snapshot"),
                "{message}"
            );
        }
        // The smallest key after "m" is enough to keep the files apart.
        assert_eq!(
            brr_entries(&open(&[next, left]).await.unwrap()).await,
            entries(&[
                (b"a", b"left"),
                (b"m", b"left"),
                (b"m\0", b"next"),
                (b"z", b"next")
            ])
        );
    });
}

/// Versions of one key inside a block leave the index usable. Both engines read
/// the newest version and return the key once.
#[test]
fn versions_inside_a_block_are_read_alike_by_both_engines() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        let db = DB::open(&opts, dir.path().join("db")).unwrap();
        db.put(b"a", b"old").unwrap();
        // The snapshot keeps the old version alive through the flush.
        let snapshot = db.snapshot();
        db.put(b"a", b"new").unwrap();
        db.put(b"b", b"1").unwrap();
        let path = flush_to_single_sst(&db);
        assert_eq!(snapshot.get(b"a").unwrap().as_deref(), Some(&b"old"[..]));
        assert_eq!(db.live_files().unwrap()[0].num_entries, 3);

        let expected = entries(&[(b"a", b"new"), (b"b", b"1")]);
        assert_eq!(rocksdb_entries(&db), expected);
        let handle = open(&[path]).await.unwrap();
        assert_eq!(brr_entries(&handle).await, expected);
        let values = handle.multi_get(&[b"a", b"b"]).await.unwrap();
        let values: Vec<Option<&[u8]>> = values.iter().map(Option::as_deref).collect();
        assert_eq!(values, [Some(&b"new"[..]), Some(&b"1"[..])]);
        for (key, value) in &expected {
            assert_eq!(handle.get(key).await.unwrap().as_deref(), Some(&value[..]));
        }
        let page = handle
            .scan_positioned(EngineScanCursor::START, 10)
            .await
            .unwrap();
        assert_eq!(page.keys, [b"a", b"b"]);
        assert_eq!(page.next, None);
    });
}

/// When versions of one key span blocks, the index holds internal keys. RocksDB
/// reads the newest version. brr would search the wrong block, so it rejects
/// the file.
#[test]
fn versions_across_blocks_are_read_by_rocksdb_and_rejected_by_brr() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        let mut block_opts = BlockBasedOptions::default();
        // One entry per block.
        block_opts.set_block_size(1);
        opts.set_block_based_table_factory(&block_opts);
        let db = DB::open(&opts, dir.path().join("db")).unwrap();
        db.put(b"a", b"old").unwrap();
        // The snapshot keeps the old version alive through the flush.
        let snapshot = db.snapshot();
        db.put(b"a", b"new").unwrap();
        let path = flush_to_single_sst(&db);

        assert_eq!(db.get(b"a").unwrap().as_deref(), Some(&b"new"[..]));
        assert_eq!(snapshot.get(b"a").unwrap().as_deref(), Some(&b"old"[..]));
        let message = open_format_error(&[path]).await;
        assert!(
            message.ends_with("multi-version SSTs are not supported"),
            "{message}"
        );
    });
}

/// RocksDB serves any key order its comparator defines. brr compares bytes, so
/// it rejects a file sorted another way.
#[test]
fn custom_comparator_is_used_by_rocksdb_and_rejected_by_brr() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::default();
        opts.set_comparator("reverse", Box::new(|a: &[u8], b: &[u8]| b.cmp(a)));
        let path = dir.path().join("reverse.sst");
        write_puts(&path, &opts, &[(b"b", b"2"), (b"a", b"1")]);

        let db = ingest(dir.path(), &mut opts, std::slice::from_ref(&path));
        assert_eq!(rocksdb_entries(&db), entries(&[(b"b", b"2"), (b"a", b"1")]));
        let message = open_format_error(&[path]).await;
        assert!(message.contains("comparator"), "{message}");
    });
}

/// brr's index stores a separator's length in 16 bits. RocksDB has no such
/// limit.
#[test]
fn long_separator_is_read_by_rocksdb_and_rejected_by_brr() {
    brr_testutil::uring::start(async {
        let longest = usize::from(u16::MAX);
        for (len, accepted) in [(longest, true), (longest + 1, false)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("long-key.sst");
            let key = vec![b'k'; len];
            write_puts(&path, &Options::default(), &[(&key, b"v")]);

            let db = ingest(
                dir.path(),
                &mut Options::default(),
                std::slice::from_ref(&path),
            );
            assert_eq!(rocksdb_entries(&db), entries(&[(&key, b"v")]));

            if accepted {
                let handle = open(&[path]).await.unwrap();
                assert_eq!(brr_entries(&handle).await, entries(&[(&key, b"v")]));
                assert_eq!(handle.get(&key).await.unwrap().as_deref(), Some(&b"v"[..]));
            } else {
                assert_eq!(
                    open_format_error(&[path]).await,
                    "separator key too long: 65536 bytes (max 65535)"
                );
            }
        }
    });
}

/// brr refuses to read an entry above the configured sizes. RocksDB reads any.
#[test]
fn oversize_entry_is_read_by_rocksdb_and_fails_reads_in_brr() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sizes.sst");
        let expected: &[(&[u8], &[u8])] = &[(b"four", b"seven b")];
        write_puts(&path, &Options::default(), expected);
        let paths = [path];
        let db = ingest(dir.path(), &mut Options::default(), &paths);
        assert_eq!(rocksdb_entries(&db), entries(expected));

        let exact = open_with_limits(&paths, EntrySizeLimits::new(4, 7))
            .await
            .unwrap();
        assert_eq!(brr_entries(&exact).await, entries(expected));
        // Every read accepts an entry exactly at the limits.
        let value = Some(&b"seven b"[..]);
        assert_eq!(exact.get(b"four").await.unwrap().as_deref(), value);
        assert!(exact.exists(b"four").await.unwrap());
        let batch = exact.multi_get(&[b"four"]).await.unwrap();
        let batch: Vec<Option<&[u8]>> = batch.iter().map(Option::as_deref).collect();
        assert_eq!(batch, [value]);
        let page = exact
            .scan_positioned(EngineScanCursor::START, 100)
            .await
            .unwrap();
        assert_eq!(page.keys, [b"four"]);
        assert_eq!(page.next, None);

        let short_key = open_with_limits(&paths, EntrySizeLimits::new(3, 7))
            .await
            .unwrap();
        assert_reads_fail(&short_key, b"four", |err| {
            matches!(err, Error::KeyTooLarge { size: 4, limit: 3 })
        })
        .await;
        let short_value = open_with_limits(&paths, EntrySizeLimits::new(4, 6))
            .await
            .unwrap();
        assert_reads_fail(&short_value, b"four", |err| {
            matches!(err, Error::ValueTooLarge { size: 7, limit: 6 })
        })
        .await;
    });
}
