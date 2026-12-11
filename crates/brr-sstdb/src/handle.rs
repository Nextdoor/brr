//! Per-thread store handles over a shared SST metadata store.

use std::sync::Arc;
use std::sync::Mutex;

use brr_sstfile::{
    get_in_block, read_raw_block, scan_in_block, try_read_resident_block, BlockHandle, BlockMeta,
    BlockReader, CompressionType, DecompressContext, GetResult, TokioBlockReader, UringBlockReader,
};
use bytes::Bytes;

use crate::sst_cache::{CachedBlock, InsertSender};
use crate::store::{ReadOnlySstStore, SstFileMeta};

// ---------------------------------------------------------------------------
// Positioned scan — public types
// ---------------------------------------------------------------------------

/// Opaque scan position within a single SSTDB store (one slot group).
///
/// Encodes a coarse block position. The intra-block field is a quantized
/// resume token, not an exact entry identifier, so resumed scans may return
/// duplicates but must not skip unread entries. Only brr-sstdb can interpret
/// the internal structure. Value 0 means "start from beginning."
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EngineScanCursor(u64);

/// Mask for the lower 36 bits used by the engine cursor.
const ENGINE_CURSOR_MASK: u64 = (1u64 << 36) - 1;

/// Bit 35 was the delta-layer flag before delta support was removed. It is
/// kept reserved: a cursor with this bit set was minted by a pre-snapshot-only
/// binary, and decoding its position bits under any split would risk skipping
/// unread keys. Such cursors restart the scan from the beginning instead —
/// duplicates, never skips.
const LEGACY_DELTA_LAYER_BIT: u64 = 1u64 << 35;

/// Number of bits available for block position (below the reserved legacy bit).
const POSITION_BITS: u32 = 35;

/// Hard ceiling for one positioned SCAN call.
///
/// The RESP layer also caps client-visible COUNT, but this safety valve keeps
/// the coarse forward-progress loop from becoming unbounded if a resume bucket
/// is unexpectedly large.
const POSITIONED_SCAN_MAX_KEYS: usize = 10_000;

impl EngineScanCursor {
    /// Cursor meaning "start from the beginning."
    pub const START: Self = Self(0);

    /// Pack into a raw u64 for embedding in higher-level cursors.
    pub fn to_raw(self) -> u64 {
        self.0
    }

    /// Unpack from a raw u64, masking to the valid 36-bit range.
    pub fn from_raw(raw: u64) -> Self {
        Self(raw & ENGINE_CURSOR_MASK)
    }

    fn is_start(self) -> bool {
        self.0 == 0
    }
}

/// Result of a positioned scan within a single SSTDB store.
pub struct PositionedScanResult {
    /// User keys found in this batch (SCAN only needs keys, not values).
    pub keys: Vec<Vec<u8>>,
    /// Next cursor position, or `None` if the store is fully exhausted.
    pub next: Option<EngineScanCursor>,
}

// ---------------------------------------------------------------------------
// Positioned scan — internal cursor encoding
// ---------------------------------------------------------------------------

struct DecodedPosition {
    block_idx: u32,
    position_token: u32,
}

/// A tombstone reaching a read path means an SST slipped past the open-time
/// rejection (its properties block under-reported deletions). The key is
/// still treated as absent — a snapshot is complete, so there is nothing for
/// a tombstone to shadow — but the violated invariant deserves a signal
/// instead of looking like an ordinary miss.
#[cold]
fn note_unexpected_tombstone(key: &[u8]) {
    tracing::warn!(
        key = %String::from_utf8_lossy(key),
        "tombstone entry on snapshot read path; treating key as absent \
         (SST properties under-reported deletions at open)"
    );
}

/// Compute bits needed for block indices: `max(1, ceil(log2(num_blocks + 1)))`.
fn block_idx_bits(num_blocks: u32) -> u32 {
    if num_blocks == 0 {
        return 1;
    }
    (32 - num_blocks.leading_zeros()).max(1)
}

fn decode_position(cursor: EngineScanCursor, num_blocks: u32) -> DecodedPosition {
    // A cursor minted by a pre-snapshot-only binary carries the old delta-layer
    // flag; its position bits describe a two-layer store shape that no longer
    // exists. Restart from the beginning rather than risk skipping unread keys.
    if cursor.to_raw() & LEGACY_DELTA_LAYER_BIT != 0 {
        return DecodedPosition {
            block_idx: 0,
            position_token: 0,
        };
    }

    let position_raw = cursor.to_raw() & ((1u64 << POSITION_BITS) - 1);

    // NOTE: The bit split between `block_idx` and `position_token` depends on
    // the store's block count at encode time. If a stale cursor survives the
    // 5-bit version check and reaches a different snapshot shape, this decode
    // can misparse the split. That is intentional and bounded: out-of-range
    // `block_idx` falls through to exhaustion, and wrong `position_token`
    // resumes only cause duplicates or early exhaustion, not skipped keys.
    let blk_bits = block_idx_bits(num_blocks);
    let ent_bits = POSITION_BITS - blk_bits;

    DecodedPosition {
        block_idx: (position_raw >> ent_bits) as u32,
        position_token: (position_raw & ((1u64 << ent_bits) - 1)) as u32,
    }
}

fn encode_position(block_idx: u32, position_token: u32, num_blocks: u32) -> EngineScanCursor {
    let blk_bits = block_idx_bits(num_blocks);
    let ent_bits = POSITION_BITS - blk_bits;

    let ent_mask = (1u64 << ent_bits) - 1;
    let position = ((block_idx as u64) << ent_bits) | ((position_token as u64) & ent_mask);

    EngineScanCursor(position)
}

fn quantize_entry_idx_to_position_token(
    entry_idx: usize,
    entries_len: usize,
    num_blocks: u32,
) -> u32 {
    let ent_bits = POSITION_BITS - block_idx_bits(num_blocks);
    if ent_bits == 0 || entries_len <= 1 {
        return 0;
    }

    let bucket_count = 1usize << ent_bits;
    let bucket_width = entries_len.div_ceil(bucket_count).max(1);
    (entry_idx / bucket_width).min(bucket_count - 1) as u32
}

fn decode_position_token_to_entry_idx(
    position_token: u32,
    entries_len: usize,
    num_blocks: u32,
) -> usize {
    let ent_bits = POSITION_BITS - block_idx_bits(num_blocks);
    if ent_bits == 0 || entries_len == 0 {
        return 0;
    }

    let bucket_count = 1usize << ent_bits;
    let bucket_width = entries_len.div_ceil(bucket_count).max(1);
    ((position_token as usize) * bucket_width).min(entries_len)
}

// ---------------------------------------------------------------------------
// Positioned scan — iteration state
// ---------------------------------------------------------------------------

/// Tracks position within the store during a positioned scan.
struct ScanState {
    /// Decoded entries from the current block.
    entries: Vec<(Vec<u8>, GetResult)>,
    /// Index into `entries` for the next entry to process.
    entry_idx: usize,
    /// Current block index in the flat index.
    block_idx: u32,
    /// Total number of blocks in the store.
    num_blocks: u32,
    /// True when all blocks have been consumed.
    exhausted: bool,
}

impl ScanState {
    fn current(&self) -> Option<(&[u8], &GetResult)> {
        self.entries
            .get(self.entry_idx)
            .map(|(k, v)| (k.as_slice(), v))
    }

    fn advance(&mut self) {
        self.entry_idx += 1;
    }

    /// Current block and coarse position token suitable for cursor encoding.
    fn position(&self) -> (u32, u32) {
        (
            self.block_idx,
            quantize_entry_idx_to_position_token(
                self.entry_idx,
                self.entries.len(),
                self.num_blocks,
            ),
        )
    }
}

/// Per-thread handle to a shared `ReadOnlySstStore` using `io_uring`.
///
/// `!Send` — holds uring file descriptors bound to the creating thread.
/// Each uring thread opens its own `StoreHandle`.
pub struct StoreHandle {
    inner: StoreHandleInner<UringBlockReader>,
}

/// Tokio-backed handle over a shared `ReadOnlySstStore`.
///
/// This is intended for tests and benchmark paths that need the same read
/// semantics without spawning dedicated uring worker threads.
pub struct TokioStoreHandle {
    inner: StoreHandleInner<TokioBlockReader>,
}

struct StoreHandleInner<R> {
    // DecompressContext listed first so it is dropped before `store`,
    // ensuring the PreparedDict references in Arc<ReadOnlySstStore>
    // remain valid for the lifetime of the decompressor.
    decompress_ctx: Mutex<DecompressContext>,
    store: Arc<ReadOnlySstStore>,
    readers: Vec<R>,
    /// Per-thread channel for sending cache misses to the background core.
    /// `None` when the block cache is disabled.
    insert_sender: Option<InsertSender>,
}

impl StoreHandle {
    /// Open uring file descriptors for every SST in the shared store.
    pub async fn open(store: Arc<ReadOnlySstStore>) -> brr_sstfile::Result<Self> {
        let direct_io = store.direct_io;
        let enable_mmap = store.enable_mmap;
        let insert_sender = store
            .sst_cache
            .as_ref()
            .map(crate::sst_cache::SstCache::create_insert_channel);
        let readers = open_uring_readers_for_metas(
            &store.metas,
            direct_io,
            enable_mmap,
            store.mmap_reclaimer.as_ref(),
        )
        .await?;
        Ok(Self {
            inner: StoreHandleInner::new(store, readers, insert_sender)?,
        })
    }

    /// Returns a reference to the shared store.
    pub fn store(&self) -> &Arc<ReadOnlySstStore> {
        self.inner.store()
    }

    /// Reclaimer to fence after all old readers have been dropped. The fence
    /// belongs to snapshot retirement, not to the request read path.
    pub fn mmap_reclaimer(&self) -> Option<&brr_sstfile::MmapReclaimer> {
        self.inner.store.mmap_reclaimer.as_ref()
    }

    /// Point lookup.
    pub async fn get(&self, key: &[u8]) -> brr_sstfile::Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    /// Multi-get with block-level dedup.
    pub async fn multi_get(&self, keys: &[&[u8]]) -> brr_sstfile::Result<Vec<Option<Bytes>>> {
        self.inner.multi_get(keys).await
    }

    /// Check if a key exists.
    pub async fn exists(&self, key: &[u8]) -> brr_sstfile::Result<bool> {
        self.inner.exists(key).await
    }

    /// Range scan: returns key-value pairs in `[start_key, end_key)` order.
    pub async fn scan(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> brr_sstfile::Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(start_key, end_key, limit).await
    }

    /// Positioned scan: resume from an opaque cursor.
    pub async fn scan_positioned(
        &self,
        cursor: EngineScanCursor,
        limit: usize,
    ) -> brr_sstfile::Result<PositionedScanResult> {
        self.inner.scan_positioned(cursor, limit).await
    }
}

impl TokioStoreHandle {
    /// Open Tokio-backed readers for every SST in the shared store.
    pub async fn open(store: Arc<ReadOnlySstStore>) -> brr_sstfile::Result<Self> {
        let insert_sender = store
            .sst_cache
            .as_ref()
            .map(crate::sst_cache::SstCache::create_insert_channel);
        let readers = open_tokio_readers_for_metas(&store.metas).await?;
        Ok(Self {
            inner: StoreHandleInner::new(store, readers, insert_sender)?,
        })
    }

    /// Returns a reference to the shared store.
    pub fn store(&self) -> &Arc<ReadOnlySstStore> {
        self.inner.store()
    }

    /// Point lookup.
    pub async fn get(&self, key: &[u8]) -> brr_sstfile::Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    /// Multi-get with block-level dedup.
    pub async fn multi_get(&self, keys: &[&[u8]]) -> brr_sstfile::Result<Vec<Option<Bytes>>> {
        self.inner.multi_get(keys).await
    }

    /// Check if a key exists.
    pub async fn exists(&self, key: &[u8]) -> brr_sstfile::Result<bool> {
        self.inner.exists(key).await
    }

    /// Range scan: returns key-value pairs in `[start_key, end_key)` order.
    pub async fn scan(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> brr_sstfile::Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(start_key, end_key, limit).await
    }

    /// Positioned scan: resume from an opaque cursor.
    pub async fn scan_positioned(
        &self,
        cursor: EngineScanCursor,
        limit: usize,
    ) -> brr_sstfile::Result<PositionedScanResult> {
        self.inner.scan_positioned(cursor, limit).await
    }
}

impl<R: BlockReader> StoreHandleInner<R> {
    fn new(
        store: Arc<ReadOnlySstStore>,
        readers: Vec<R>,
        insert_sender: Option<InsertSender>,
    ) -> brr_sstfile::Result<Self> {
        Ok(Self {
            decompress_ctx: Mutex::new(DecompressContext::new()?),
            store,
            readers,
            insert_sender,
        })
    }

    fn store(&self) -> &Arc<ReadOnlySstStore> {
        &self.store
    }

    async fn get(&self, key: &[u8]) -> brr_sstfile::Result<Option<Bytes>> {
        match self.get_result(key).await? {
            GetResult::Found(v) => Ok(Some(v)),
            GetResult::Tombstone => {
                note_unexpected_tombstone(key);
                Ok(None)
            }
            GetResult::NotFound => Ok(None),
        }
    }

    async fn multi_get(&self, keys: &[&[u8]]) -> brr_sstfile::Result<Vec<Option<Bytes>>> {
        Ok(self
            .multi_get_results(keys)
            .await?
            .into_iter()
            .zip(keys)
            .map(|(r, key)| match r {
                GetResult::Found(v) => Some(v),
                GetResult::Tombstone => {
                    note_unexpected_tombstone(key);
                    None
                }
                GetResult::NotFound => None,
            })
            .collect())
    }

    async fn exists(&self, key: &[u8]) -> brr_sstfile::Result<bool> {
        Ok(self.get(key).await?.is_some())
    }

    async fn scan(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> brr_sstfile::Result<Vec<(Vec<u8>, Bytes)>> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let blocks = self.store.index.resolve_range(start_key, end_key);
        let mut results = Vec::new();

        for resolved in &blocks {
            let meta = &self.store.metas[resolved.reader_idx];

            let scan_range = |data: &[u8], block_meta: &BlockMeta| {
                scan_in_block(
                    data,
                    block_meta,
                    start_key,
                    Some(end_key),
                    &self.store.size_limits,
                )
            };
            let entries = self
                .use_cached_or_read(
                    &self.readers[resolved.reader_idx],
                    meta,
                    resolved.handle,
                    scan_range,
                )
                .await?;
            // Tombstones cannot appear in a snapshot store (rejected at open);
            // filtering here keeps a mislabeled entry from surfacing as data.
            results.extend(entries.into_iter().filter_map(|(key, r)| match r {
                GetResult::Found(v) => Some((key, v)),
                GetResult::Tombstone => {
                    note_unexpected_tombstone(&key);
                    None
                }
                GetResult::NotFound => None,
            }));
            if results.len() >= limit {
                results.truncate(limit);
                break;
            }
        }

        Ok(results)
    }

    async fn get_result(&self, key: &[u8]) -> brr_sstfile::Result<GetResult> {
        if self.readers.is_empty() {
            return Ok(GetResult::NotFound);
        }

        let resolved = match self.store.index.resolve(key) {
            Some(r) => r,
            None => return Ok(GetResult::NotFound),
        };

        let meta = &self.store.metas[resolved.reader_idx];
        let reader = &self.readers[resolved.reader_idx];

        // With bloom filters disabled the probe is skipped even if a filter
        // is loaded.
        let bloom = meta
            .bloom_filter
            .as_ref()
            .filter(|_| self.store.use_bloom_filters);

        // Bloom-first ordering: probe before the in-memory sources. A
        // negative is definitive (no false negatives over a complete
        // snapshot), so it skips the block-cache lookup and the
        // residency-probe syscall outright, at the cost of one probe on
        // every hit.
        if self.store.bloom_filters_first {
            if let Some(bloom) = bloom {
                if !bloom.may_contain(key) {
                    return Ok(GetResult::NotFound);
                }
            }
        }

        // The block search. Captures only `Copy` data, so the closure is `Copy`
        // and can be reused across the in-memory and disk paths.
        let do_get = |data: &[u8], block_meta: &BlockMeta| {
            get_in_block(data, block_meta, key, &self.store.size_limits)
        };

        // In-memory sources (cache, then resident mmap) — they search the
        // actual bytes, so neither needs the bloom for correctness.
        if let Some(result) = self.try_in_memory(reader, meta, resolved.handle, do_get)? {
            return Ok(result);
        }

        // Default ordering: the bloom guards only the disk read, so probe it
        // once the in-memory sources miss.
        if !self.store.bloom_filters_first {
            if let Some(bloom) = bloom {
                if !bloom.may_contain(key) {
                    return Ok(GetResult::NotFound);
                }
            }
        }

        self.read_and_use_data_block(reader, meta, resolved.handle, do_get)
            .await
    }

    async fn multi_get_results(&self, keys: &[&[u8]]) -> brr_sstfile::Result<Vec<GetResult>> {
        if self.readers.is_empty() {
            return Ok((0..keys.len()).map(|_| GetResult::NotFound).collect());
        }

        let mut results: Vec<GetResult> = (0..keys.len()).map(|_| GetResult::NotFound).collect();
        let groups = self.store.index.resolve_multi(keys);

        for (reader_idx, handle, key_entries) in groups.values() {
            let meta = &self.store.metas[*reader_idx];
            let reader = &self.readers[*reader_idx];

            // With bloom filters disabled every key stays live even if a
            // filter is loaded.
            let bloom = meta
                .bloom_filter
                .as_ref()
                .filter(|_| self.store.use_bloom_filters);

            // Bloom-first ordering: reject definitively-absent keys before
            // any in-memory search (their results stay NotFound). The default
            // ordering keeps every key live until the in-memory sources miss,
            // and defers building its filtered Vec to that miss so the warm
            // path stays allocation-free.
            let pre_filtered: Option<Vec<&(usize, &[u8])>> = match bloom {
                Some(bloom) if self.store.bloom_filters_first => Some(
                    key_entries
                        .iter()
                        .filter(|(_, user_key)| bloom.may_contain(user_key))
                        .collect(),
                ),
                _ => None,
            };
            if pre_filtered.as_ref().is_some_and(Vec::is_empty) {
                continue;
            }

            // In-memory sources (cache, then resident mmap): search the live
            // keys against the borrowed bytes.
            let found = self.try_in_memory(reader, meta, *handle, |data, block_meta| {
                match &pre_filtered {
                    Some(live) => {
                        for &&(key_idx, user_key) in live {
                            results[key_idx] =
                                get_in_block(data, block_meta, user_key, &self.store.size_limits)?;
                        }
                    }
                    None => {
                        for &(key_idx, user_key) in key_entries {
                            results[key_idx] =
                                get_in_block(data, block_meta, user_key, &self.store.size_limits)?;
                        }
                    }
                }
                Ok(())
            })?;
            if found.is_some() {
                continue;
            }

            // Miss: reuse the bloom-first set, or (default ordering) bloom-
            // filter the keys now — then one read + decompress per block
            // regardless of how many of its keys are requested.
            let live_entries: Vec<&(usize, &[u8])> = match pre_filtered {
                Some(live) => live,
                None => match bloom {
                    Some(bloom) => key_entries
                        .iter()
                        .filter(|(_, user_key)| bloom.may_contain(user_key))
                        .collect(),
                    None => key_entries.iter().collect(),
                },
            };
            if live_entries.is_empty() {
                continue;
            }

            self.read_and_use_data_block(reader, meta, *handle, |data, block_meta| {
                for &&(key_idx, user_key) in &live_entries {
                    results[key_idx] =
                        get_in_block(data, block_meta, user_key, &self.store.size_limits)?;
                }
                Ok(())
            })
            .await?;
        }

        Ok(results)
    }

    // -----------------------------------------------------------------------
    // Positioned scan implementation
    // -----------------------------------------------------------------------

    /// Resume a scan from an opaque cursor.
    ///
    /// Returns up to `limit` user keys and the cursor to continue from. Since
    /// the cursor's intra-block field is coarse, the engine may over-return
    /// within the current bucket so the next cursor advances and the client can
    /// make forward progress without skipping unread keys.
    ///
    /// The cursor's bit split also depends on the block count at encode time.
    /// If a stale cursor survives the 5-bit version check and reaches a
    /// different snapshot shape, decode can misparse `block_idx` versus
    /// `position_token`. That is still bounded to duplicates or early
    /// exhaustion; it must not panic or skip unread keys.
    ///
    /// `None` cursor means the store is fully exhausted.
    async fn scan_positioned(
        &self,
        cursor: EngineScanCursor,
        limit: usize,
    ) -> brr_sstfile::Result<PositionedScanResult> {
        if limit > POSITIONED_SCAN_MAX_KEYS {
            return Err(brr_sstfile::Error::Format(format!(
                "SCAN COUNT exceeds maximum {POSITIONED_SCAN_MAX_KEYS}"
            )));
        }

        let num_blocks = self.store.index.num_blocks();

        if num_blocks == 0 {
            return Ok(PositionedScanResult {
                keys: Vec::new(),
                next: None,
            });
        }
        if limit == 0 {
            return Ok(PositionedScanResult {
                keys: Vec::new(),
                next: Some(cursor),
            });
        }

        let mut state = if cursor.is_start() {
            self.init_scan_state(0, 0).await?
        } else {
            let decoded = decode_position(cursor, num_blocks);
            self.init_scan_state(decoded.block_idx, decoded.position_token)
                .await?
        };

        let mut keys = Vec::new();
        loop {
            self.ensure_scan_current(&mut state).await?;

            let prospective_next = encode_next_cursor(&state, num_blocks);
            if keys.len() >= limit && prospective_next != Some(cursor) {
                return Ok(PositionedScanResult {
                    keys,
                    next: prospective_next,
                });
            }
            if keys.len() >= POSITIONED_SCAN_MAX_KEYS && prospective_next == Some(cursor) {
                return Err(brr_sstfile::Error::Format(format!(
                    "SCAN internal forward-progress limit exceeded ({POSITIONED_SCAN_MAX_KEYS} keys needed to advance coarse cursor)"
                )));
            }

            match state.current() {
                None => break,
                Some((key, value)) => {
                    match value {
                        GetResult::Found(_) => keys.push(key.to_vec()),
                        GetResult::Tombstone => note_unexpected_tombstone(key),
                        GetResult::NotFound => {}
                    }
                    state.advance();
                }
            }
        }

        Ok(PositionedScanResult { keys, next: None })
    }

    /// Load the initial block and position at a coarse resume token.
    async fn init_scan_state(
        &self,
        start_block: u32,
        start_position_token: u32,
    ) -> brr_sstfile::Result<ScanState> {
        let num_blocks = self.store.index.num_blocks();

        if num_blocks == 0 || start_block >= num_blocks {
            return Ok(ScanState {
                entries: Vec::new(),
                entry_idx: 0,
                block_idx: start_block.min(num_blocks),
                num_blocks,
                exhausted: true,
            });
        }

        let entries = self.load_scan_block(start_block).await?;
        let start_entry_idx =
            decode_position_token_to_entry_idx(start_position_token, entries.len(), num_blocks);
        Ok(ScanState {
            entry_idx: start_entry_idx,
            entries,
            block_idx: start_block,
            num_blocks,
            exhausted: false,
        })
    }

    /// Ensure the scan state has a valid current entry, loading blocks as needed.
    async fn ensure_scan_current(&self, state: &mut ScanState) -> brr_sstfile::Result<()> {
        while state.entry_idx >= state.entries.len() && !state.exhausted {
            let next_block = state.block_idx + 1;
            if next_block >= state.num_blocks {
                state.exhausted = true;
                break;
            }
            state.block_idx = next_block;
            state.entries = self.load_scan_block(next_block).await?;
            state.entry_idx = 0;
        }
        Ok(())
    }

    /// Read and decode all entries from a single block.
    async fn load_scan_block(
        &self,
        block_idx: u32,
    ) -> brr_sstfile::Result<Vec<(Vec<u8>, GetResult)>> {
        let resolved = match self.store.index.resolve_at(block_idx) {
            Some(r) => r,
            None => return Ok(Vec::new()),
        };
        let meta = &self.store.metas[resolved.reader_idx];

        let scan_all = |data: &[u8], block_meta: &BlockMeta| {
            scan_in_block(data, block_meta, b"", None, &self.store.size_limits)
        };
        self.use_cached_or_read(
            &self.readers[resolved.reader_idx],
            meta,
            resolved.handle,
            scan_all,
        )
        .await
    }

    /// Look up this block in the experimental block cache, if one is configured.
    fn cached_block(&self, meta: &SstFileMeta, handle: BlockHandle) -> Option<Arc<CachedBlock>> {
        self.store
            .sst_cache
            .as_ref()
            .and_then(|c| c.get(meta.file_id, handle.offset))
    }

    /// Try the in-memory block sources — the block cache, then a page-cache
    /// resident mmap borrow — running `f` over the borrowed bytes. `None` means
    /// neither hit, so the caller falls through to the io_uring read. Neither
    /// source consults the bloom: both search the actual block bytes. Used by
    /// the point-lookup paths (GET, multi-GET).
    fn try_in_memory<T>(
        &self,
        reader: &impl BlockReader,
        meta: &SstFileMeta,
        handle: BlockHandle,
        f: impl FnOnce(&[u8], &BlockMeta) -> brr_sstfile::Result<T>,
    ) -> brr_sstfile::Result<Option<T>> {
        if let Some(cached) = self.cached_block(meta, handle) {
            return Ok(Some(self.use_cached_data_block(&cached, meta, f)?));
        }
        self.try_use_resident_data_block(reader, meta, handle, f)
    }

    /// Run `f` over this block from the cache if present, else from an io_uring
    /// read. The scan counterpart to [`Self::try_in_memory`]: no resident tier
    /// (scan sweeps are cold, so a residency probe per block rarely pays off)
    /// and no bloom (a range scan has no single key to test).
    async fn use_cached_or_read<T>(
        &self,
        reader: &impl BlockReader,
        meta: &SstFileMeta,
        handle: BlockHandle,
        f: impl FnOnce(&[u8], &BlockMeta) -> brr_sstfile::Result<T>,
    ) -> brr_sstfile::Result<T> {
        if let Some(cached) = self.cached_block(meta, handle) {
            self.use_cached_data_block(&cached, meta, f)
        } else {
            self.read_and_use_data_block(reader, meta, handle, f).await
        }
    }

    /// Decompress a cached block into the scratch and run `f` over the borrowed
    /// bytes. Cache-hit counterpart to [`Self::read_and_use_data_block`]; reuses
    /// the cached `BlockMeta` (no re-parse). Uncompressed blocks pass through
    /// `decompress_into_buf` with no copy.
    fn use_cached_data_block<T>(
        &self,
        cached: &CachedBlock,
        meta: &SstFileMeta,
        f: impl FnOnce(&[u8], &BlockMeta) -> brr_sstfile::Result<T>,
    ) -> brr_sstfile::Result<T> {
        let mut guard = self.decompress_ctx.lock().unwrap();
        let data = guard.decompress_into_buf(
            &cached.raw.data,
            cached.raw.compression,
            meta.prepared_dict.as_ref(),
        )?;
        f(data, &cached.meta)
    }

    /// Decompress `body` into the scratch, parse its `BlockMeta`, and run `f`
    /// over the borrowed bytes under one lock hold with no `.await`; returns
    /// `f`'s result plus the parsed meta (a caching caller reuses it). Shared
    /// core of the resident fast path and the io_uring miss read.
    ///
    /// The lock is uncontended on the uring hot path (the handle is `!Send` and
    /// per-thread); it is a `Mutex` only because `TokioStoreHandle` shares this
    /// type.
    fn decompress_parse_and_use<T>(
        &self,
        body: &[u8],
        compression: CompressionType,
        meta: &SstFileMeta,
        f: impl FnOnce(&[u8], &BlockMeta) -> brr_sstfile::Result<T>,
    ) -> brr_sstfile::Result<(T, BlockMeta)> {
        let mut guard = self.decompress_ctx.lock().unwrap();
        let data = guard.decompress_into_buf(body, compression, meta.prepared_dict.as_ref())?;
        let block_meta = BlockMeta::parse(data, false, false)?;
        let result = f(data, &block_meta)?;
        Ok((result, block_meta))
    }

    /// Resident fast path: if the block's pages are page-cache resident, borrow
    /// them zero-copy, decode via [`Self::decompress_parse_and_use`], and run
    /// `f`. `None` means not resident — the caller falls through to I/O. A
    /// resident hit is not re-cached.
    ///
    /// `body` borrows the live mmap, and the residency probe + reads are a
    /// TOCTOU on residency — but benign: a lost race just refaults an evicted
    /// page (correct bytes, slower, never UB), and the borrow is tied to
    /// `reader`, which outlives the call. INVARIANT: this method stays
    /// non-`async` — a yield between probe and read would widen the race window,
    /// so keeping it synchronous makes that impossible.
    fn try_use_resident_data_block<T>(
        &self,
        reader: &impl BlockReader,
        meta: &SstFileMeta,
        handle: BlockHandle,
        f: impl FnOnce(&[u8], &BlockMeta) -> brr_sstfile::Result<T>,
    ) -> brr_sstfile::Result<Option<T>> {
        let Some(resident) =
            try_read_resident_block(reader, &meta.footer, handle, self.store.verify_checksums)
        else {
            return Ok(None);
        };
        let (body, compression) = resident?;
        let (result, _meta) = self.decompress_parse_and_use(body, compression, meta, f)?;
        Ok(Some(result))
    }

    /// Read a data block via io_uring, decode it through
    /// [`Self::decompress_parse_and_use`], and forward the compressed block to
    /// the cache (reusing the parsed `BlockMeta`). The miss-path read for GET,
    /// multi-GET, and scan; callers must check the cache first. Recorded as a
    /// `sst.block.read` miss inside `read_raw_block`.
    async fn read_and_use_data_block<T>(
        &self,
        reader: &impl BlockReader,
        meta: &SstFileMeta,
        handle: BlockHandle,
        f: impl FnOnce(&[u8], &BlockMeta) -> brr_sstfile::Result<T>,
    ) -> brr_sstfile::Result<T> {
        let raw = read_raw_block(reader, &meta.footer, handle, self.store.verify_checksums).await?;

        // No `.await` past the read: decode under one lock hold via the shared
        // core (same as the resident fast path), then cache the compressed block.
        let (result, block_meta) =
            self.decompress_parse_and_use(&raw.data, raw.compression, meta, f)?;

        // Send to background core for caching (non-blocking, lossy).
        if let Some(sender) = self.insert_sender.as_ref() {
            sender.try_send(
                reader.file_id(),
                handle.offset,
                CachedBlock {
                    raw,
                    meta: block_meta,
                },
            );
        }

        Ok(result)
    }
}

/// Encode the next cursor from the current scan state.
///
/// `None` means the store is fully exhausted.
fn encode_next_cursor(state: &ScanState, num_blocks: u32) -> Option<EngineScanCursor> {
    state.current()?;
    let (block_idx, position_token) = state.position();
    Some(encode_position(block_idx, position_token, num_blocks))
}

async fn open_uring_readers_for_metas(
    metas: &[SstFileMeta],
    direct_io: bool,
    enable_mmap: bool,
    mmap_reclaimer: Option<&brr_sstfile::MmapReclaimer>,
) -> brr_sstfile::Result<Vec<UringBlockReader>> {
    let mut readers = Vec::with_capacity(metas.len());
    for meta in metas {
        let reader = match mmap_reclaimer {
            Some(reclaimer) => {
                UringBlockReader::open_with_reclaimer(
                    &meta.path,
                    meta.file_id,
                    direct_io,
                    enable_mmap,
                    reclaimer.clone(),
                )
                .await
            }
            None => {
                UringBlockReader::open_with_id(&meta.path, meta.file_id, direct_io, enable_mmap)
                    .await
            }
        }
        .map_err(brr_sstfile::Error::Io)?;
        readers.push(reader);
    }
    Ok(readers)
}

async fn open_tokio_readers_for_metas(
    metas: &[SstFileMeta],
) -> brr_sstfile::Result<Vec<TokioBlockReader>> {
    let mut readers = Vec::with_capacity(metas.len());
    for meta in metas {
        let reader = TokioBlockReader::open_with_id(&meta.path, meta.file_id)
            .await
            .map_err(brr_sstfile::Error::Io)?;
        readers.push(reader);
    }
    Ok(readers)
}

#[cfg(test)]
mod tests;
