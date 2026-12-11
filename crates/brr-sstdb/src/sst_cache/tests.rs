use super::*;
use brr_sstfile::CompressionType;
use bytes::Bytes;

fn make_cached_block(data: &[u8]) -> CachedBlock {
    // Build a minimal valid SST block: [restart_offset=0 (4B)][num_restarts=1 (4B)]
    // so that BlockMeta::parse succeeds. The actual test data is in the raw bytes.
    let mut block_data = data.to_vec();
    block_data.extend_from_slice(&0_u32.to_le_bytes()); // restart offset 0
    block_data.extend_from_slice(&1_u32.to_le_bytes()); // num_restarts = 1
    let block = brr_sstfile::Block::new(Bytes::from(block_data)).unwrap();
    CachedBlock {
        raw: RawBlock {
            data: Bytes::copy_from_slice(data),
            compression: CompressionType::None,
        },
        meta: block.meta().clone(),
    }
}

fn make_cache(budget: u64) -> (SstCache, tokio::runtime::Runtime) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let cache = SstCache::new(budget);
    let _background = cache.spawn_background_core(rt.handle());
    (cache, rt)
}

#[test]
fn test_initial_state() {
    let (cache, _rt) = make_cache(1_000_000);
    assert_eq!(cache.total_budget(), 1_000_000);
    assert_eq!(cache.committed_overhead(), 0);
    assert_eq!(cache.effective_capacity(), 1_000_000);
    assert_eq!(cache.weighted_size(), 0);
    assert_eq!(cache.stats(), (0, 0));
}

#[test]
fn test_get_miss_increments_counter() {
    let (cache, _rt) = make_cache(1_000_000);
    assert!(cache.get(1, 0).is_none());
    assert_eq!(cache.stats(), (0, 1));
}

#[test]
fn test_insert_and_get() {
    let (cache, rt) = make_cache(1_000_000);
    let sender = cache.create_insert_channel();
    let block = make_cached_block(b"hello");

    sender.try_send(1, 0, block);

    // Run the background core briefly to process the insert.
    rt.block_on(async {
        tokio::time::sleep(Duration::from_millis(50)).await;
    });

    let result = cache.get(1, 0);
    assert!(result.is_some());
    assert_eq!(result.unwrap().raw.data.as_ref(), b"hello");
    assert_eq!(cache.stats(), (1, 0));
}

#[test]
fn test_reserve_and_release() {
    let (cache, _rt) = make_cache(1000);

    let r1 = cache.try_reserve(300).unwrap();
    assert_eq!(cache.committed_overhead(), 300);
    assert_eq!(cache.effective_capacity(), 700);

    let r2 = cache.try_reserve(400).unwrap();
    assert_eq!(cache.committed_overhead(), 700);
    assert_eq!(cache.effective_capacity(), 300);

    drop(r1);
    assert_eq!(cache.committed_overhead(), 400);
    assert_eq!(cache.effective_capacity(), 600);

    drop(r2);
    assert_eq!(cache.committed_overhead(), 0);
    assert_eq!(cache.effective_capacity(), 1000);
}

#[test]
fn test_reserve_exceeds_budget() {
    let (cache, _rt) = make_cache(1000);
    let _r = cache.try_reserve(600).unwrap();
    let err = cache.try_reserve(500).unwrap_err();
    assert_eq!(err.requested, 500);
    assert_eq!(err.committed, 600);
    assert_eq!(err.budget, 1000);
}

#[test]
fn test_insert_channel_full_drops_silently() {
    let (cache, _rt) = make_cache(1_000_000);
    let sender = cache.create_insert_channel();

    // Fill the channel beyond capacity (256 entries).
    for i in 0..300u64 {
        sender.try_send(i, 0, make_cached_block(b"x"));
    }
    // Should not panic. Some inserts are dropped.
}

#[test]
fn test_clone_is_cheap() {
    let (cache, _rt) = make_cache(1000);
    let clone = cache.clone();
    let _r = cache.try_reserve(100).unwrap();
    assert_eq!(clone.committed_overhead(), 100);
}

#[test]
fn test_reserve_error_display() {
    let err = ReserveError {
        requested: 500,
        committed: 800,
        budget: 1000,
    };
    let msg = err.to_string();
    assert!(msg.contains("500"));
    assert!(msg.contains("800"));
    assert!(msg.contains("1000"));
}
