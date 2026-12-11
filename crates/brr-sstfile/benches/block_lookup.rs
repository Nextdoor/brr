//! Warm in-block lookups; block/query construction is outside timing.
//! Compare before/after binaries pinned to the same CPU. Uses jemalloc,
//! matching the server, with no allocation counter in the timed path.

#[path = "../tests/support/block_lookup.rs"]
mod fixture;

use std::hint::black_box;
use std::time::Instant;

use brr_sstfile::{Block, EntrySizeLimits, GetResult};

#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const LOOKUPS: usize = 1_000_000;

fn measure(name: &str, block: &Block, queries: &[&[u8]], expect_found: bool) {
    let limits = EntrySizeLimits::default();
    for key in queries {
        let result = block.get_with_context(key, &limits).unwrap();
        if expect_found {
            assert!(matches!(result, GetResult::Found(value) if value.as_ref() == fixture::VALUE));
        } else {
            assert!(matches!(result, GetResult::NotFound | GetResult::Tombstone));
        }
    }
    for i in 0..10_000 {
        black_box(
            block
                .get_with_context(black_box(queries[i % queries.len()]), &limits)
                .unwrap(),
        );
    }
    let start = Instant::now();
    for i in 0..LOOKUPS {
        black_box(
            block
                .get_with_context(black_box(queries[i % queries.len()]), &limits)
                .unwrap(),
        );
    }
    println!(
        "{name} ns/op={:.2}",
        start.elapsed().as_nanos() as f64 / LOOKUPS as f64
    );
}

fn main() {
    let keys: Vec<Vec<u8>> = (0..64)
        .map(|i| format!("customer:features:{i:08}").into_bytes())
        .collect();
    let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let block = fixture::block(&refs, 16, 1);
    let restart_queries: Vec<&[u8]> = refs.iter().step_by(16).copied().collect();
    let walk_queries: Vec<&[u8]> = refs.iter().skip(15).step_by(16).copied().collect();
    measure("restart_hit", &block, &restart_queries, true);
    measure("early_miss", &block, &[b"a"], false);
    measure("walk_hit", &block, &walk_queries, true);
    measure("walk_miss", &block, &[b"z"], false);
    let tombstones = fixture::block(&refs, 16, 0);
    measure("restart_tombstone", &tombstones, &restart_queries, false);
    let growing = fixture::block(&[b"a", b"ab", b"abc", b"abcd"], 4, 1);
    measure("growing_key_hit", &growing, &[b"abcd"], true);
    let long_keys: Vec<Vec<u8>> = (0..16)
        .map(|i| [vec![b'x'; 256], format!("{i:08}").into_bytes()].concat())
        .collect();
    let long_refs: Vec<&[u8]> = long_keys.iter().map(Vec::as_slice).collect();
    let long = fixture::block(&long_refs, 16, 1);
    measure("long_restart_hit", &long, &[long_refs[0]], true);
    measure("long_walk_hit", &long, &[long_refs[15]], true);
}
