//! Warm Bloom lookups over real partitioned RocksDB SSTs. Fixture creation,
//! opening, and query generation are outside the timed region. Both present
//! and absent probes spread across the file; absent keys extend a present key.
//!
//! Compare the same benchmark binary built before/after a routing change:
//! `direnv exec . cargo bench -p brr-sstfile --bench bloom_partition`
//! Pin both binaries to the same allowed CPU with `taskset -c` for an A/B.

use std::hint::black_box;
use std::time::Instant;

use brr_sstfile::{SstBloomFilter, SstReader, SyncBlockReader};
use brr_testutil::sst::SstBuilder;

const NUM_KEYS: usize = 262_144;
const NUM_QUERIES: usize = 65_536;
const PASSES: usize = 16;

#[derive(Clone, Copy, Debug)]
enum KeyShape {
    Binary,
    Namespaced,
    PrefixTies,
}

impl KeyShape {
    fn key(self, i: usize) -> Vec<u8> {
        match self {
            Self::Binary => (i as u64).to_be_bytes().to_vec(),
            Self::Namespaced => format!("customer:features:{i:012}").into_bytes(),
            // Separators within one group share more than eight bytes even
            // after removing the file-wide common prefix.
            Self::PrefixTies => {
                format!("customer:{:04}:fixed-subfield:{:012}", i / 4096, i % 4096).into_bytes()
            }
        }
    }
}

async fn fixture(shape: KeyShape, metadata_size: usize, num_keys: usize) -> SstBloomFilter {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bloom.sst");
    let mut opts = rocksdb::Options::default();
    opts.set_compression_type(rocksdb::DBCompressionType::None);
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_opts.set_bloom_filter(10.0, false);
    block_opts.set_partition_filters(true);
    block_opts.set_metadata_block_size(metadata_size);
    opts.set_block_based_table_factory(&block_opts);
    let mut builder = SstBuilder::new(&path, &opts).unwrap();
    for i in 0..num_keys {
        builder.put(&shape.key(i), &[42; 32]).unwrap();
    }
    builder.finish().unwrap();
    let reader = SyncBlockReader::open(&path).await.unwrap();
    SstReader::open(reader)
        .await
        .unwrap()
        .take_bloom_filter()
        .expect("fixture must contain a Bloom filter")
}

fn queries(shape: KeyShape, num_keys: usize, absent: bool) -> Vec<Vec<u8>> {
    let mut rng = 0x1234_5678_9abc_def0u64;
    (0..NUM_QUERIES)
        .map(|_| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let mut key = shape.key(rng as usize % num_keys);
            if absent {
                key.push(0);
            }
            key
        })
        .collect()
}

fn measure(filter: &SstBloomFilter, queries: &[Vec<u8>], absent: bool) -> (f64, usize) {
    let filter = black_box(filter);
    let expected: usize = queries
        .iter()
        .map(|key| usize::from(filter.may_contain(key)))
        .sum();
    if !absent {
        assert_eq!(expected, queries.len(), "Bloom false negative");
    }
    // Several complete sweeps warm the query and filter working sets.
    for _ in 0..4 {
        for key in queries {
            black_box(filter.may_contain(black_box(key)));
        }
    }
    let start = Instant::now();
    let mut positives = 0;
    for _ in 0..PASSES {
        for key in queries {
            positives += usize::from(black_box(filter.may_contain(black_box(key))));
        }
    }
    let elapsed = start.elapsed();
    assert_eq!(positives, expected * PASSES);
    (
        elapsed.as_nanos() as f64 / (queries.len() * PASSES) as f64,
        expected,
    )
}

fn main() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for shape in [KeyShape::Binary, KeyShape::Namespaced, KeyShape::PrefixTies] {
        // A small-file control, then two partition sizes over the same keyset.
        for (num_keys, metadata_size) in [(256, 4096), (NUM_KEYS, 4096), (NUM_KEYS, 512)] {
            let filter = runtime.block_on(fixture(shape, metadata_size, num_keys));
            for absent in [false, true] {
                let queries = queries(shape, num_keys, absent);
                let (ns, positives) = measure(&filter, &queries, absent);
                println!(
                    "{shape:?} keys={num_keys} metadata={metadata_size} absent={absent} ns/op={ns:.2} positives={positives}/{} heap_bytes={}",
                    queries.len(),
                    filter.heap_size(),
                );
            }
        }
    }
}
