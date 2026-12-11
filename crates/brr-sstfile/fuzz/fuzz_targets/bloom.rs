//! Fuzz target for standalone bloom-filter block parsing.
//!
//! Consumes raw bytes as a filter-block body — the decompressed,
//! checksum-stripped form the read path hands to the bloom parser — and feeds
//! it to both parse entry points, then probes membership on any successfully
//! parsed filter.
//!
//! Bloom parsing is integer-arithmetic-on-untrusted-length code: the metadata
//! trailer drives `num_probes`, `num_lines`, and the cache-line geometry, and a
//! bad combination could send the `may_contain` probe loop off the end of the
//! data region. In `sst_open` this parser is effectively cold — it sits behind a
//! coherent footer → metaindex → filter-handle chain the fuzzer cannot keep
//! valid while mutating the bloom region — so this standalone target is what
//! actually exercises it, mirroring why `block_data` / `block_index` exist
//! alongside `sst_open`.
//!
//! Input is raw bytes (not an `Arbitrary` struct) so a real bloom block dropped
//! into the corpus (see the `bloom` seeds from `gen_fuzz_seeds`) maps directly
//! onto the input and the dictionary tokens line up with the on-the-wire trailer
//! format.
//!
//! Both parsers are driven: the strict [`SstBloomFilter::from_block`] (the
//! ticket's target) and the RocksDB-compatible [`SstBloomFilter::from_block_rocksdb_compatible`]
//! (the production read path, whose degradation branches redo the same untrusted
//! arithmetic). The only assertion is that `may_contain` is deterministic; the
//! real invariant — no panic / no out-of-bounds read in the length-driven probe
//! loop — is enforced for free by libFuzzer + ASAN simply by running the probes.

#![no_main]

use brr_sstfile::SstBloomFilter;
use bytes::Bytes;
use libfuzzer_sys::fuzz_target;

/// Probe a parsed filter with a spread of keys derived from the raw input (so
/// libFuzzer's mutations steer the probed key space) plus fixed edges, asserting
/// each query is deterministic.
fn probe(filter: &SstBloomFilter, data: &[u8]) {
    let head = &data[..data.len().min(16)];
    let tail = &data[data.len().saturating_sub(16)..];
    for key in [b"".as_slice(), data, head, tail] {
        let first = filter.may_contain(key);
        // Identical immutable state + identical query must yield the same answer.
        assert_eq!(
            first,
            filter.may_contain(key),
            "may_contain is not deterministic"
        );
    }
}

fuzz_target!(|data: &[u8]| {
    let bytes = Bytes::copy_from_slice(data);

    // Strict parser — the direct target. Rejects malformed metadata outright.
    if let Ok(filter) = SstBloomFilter::from_block(bytes.clone()) {
        probe(&filter, data);
    }

    // Production RocksDB-compatible parser — same length arithmetic plus the
    // always-true / always-false degradation branches.
    if let Ok(filter) = SstBloomFilter::from_block_rocksdb_compatible(bytes) {
        probe(&filter, data);
    }
});
