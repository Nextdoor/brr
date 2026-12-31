//! Flat index over the snapshot's SST files.

use std::collections::HashMap;

use brr_sstfile::{BlockHandle, BlockReader, Error, SstReader};

/// One entry in the flat index: a separator key pointing to a data block.
pub(crate) struct FlatIndexEntry {
    /// Byte offset into `SharedIndex::key_data`.
    key_offset: u32,
    /// Length of the separator key in bytes.
    key_len: u16,
    /// Index into the readers/metas array.
    reader_idx: u16,
    /// Handle to the data block in the SST file.
    handle: BlockHandle,
}

impl FlatIndexEntry {
    /// Describe a separator of `key_len` bytes stored at `key_offset`, or fail
    /// when either number does not fit its field.
    fn new(
        key_offset: usize,
        key_len: usize,
        reader_idx: u16,
        handle: BlockHandle,
    ) -> brr_sstfile::Result<Self> {
        let key_offset = u32::try_from(key_offset).map_err(|_| {
            Error::Format(format!(
                "flat index key_data exceeds 4GB ({key_offset} bytes)"
            ))
        })?;
        let key_len = u16::try_from(key_len).map_err(|_| {
            Error::Format(format!(
                "separator key too long: {key_len} bytes (max {})",
                u16::MAX
            ))
        })?;
        Ok(Self {
            key_offset,
            key_len,
            reader_idx,
            handle,
        })
    }
}

/// Result of resolving a single key against the index.
pub(crate) struct ResolvedBlock {
    /// Index into the readers/metas array.
    pub reader_idx: usize,
    /// Handle to the data block in the SST file.
    pub handle: BlockHandle,
}

/// Compact flat index over a set of SST files.
///
/// `Send + Sync` — contains only plain data (no readers, no generic param).
/// At construction time, walks every index block in every SST and extracts
/// all `(separator_key, BlockHandle)` pairs into a single sorted array.
/// At lookup time, one `partition_point` on pre-materialized byte keys
/// resolves the data block — zero varint decoding on the hot path.
pub(crate) struct SharedIndex {
    flat_entries: Vec<FlatIndexEntry>,
    key_data: Vec<u8>,
    /// Big-endian 8 bytes of each separator key taken *after* stripping
    /// `common_prefix` (zero-padded), parallel to `flat_entries`.
    /// Binary-search probes compare this dense `u64` array first and touch
    /// `key_data` only on prefix ties, which keeps most probes inside a few
    /// cache lines instead of chasing `key_offset` indirections. Stripping
    /// the shared prefix spends all 8 bytes on discriminating content, so
    /// namespaced keyspaces (`bench:<n>`, `user:<id>`, …) rarely tie.
    /// Padded-prefix order agrees with lexicographic byte order whenever
    /// the prefixes differ, so only `Equal` needs the full key comparison.
    key_prefixes: Vec<u64>,
    /// Every `TOP_SAMPLE_INTERVAL`-th entry of `key_prefixes`, laid out in
    /// Eytzinger (BFS) order with a dummy at slot 0: node `k`'s children
    /// are `2k`/`2k+1`, valid nodes are `1..=sample count`. BFS order keeps
    /// whole tree levels cache-resident (sorted order only keeps midpoints
    /// hot), and every descendant's address is known before a comparison
    /// resolves, so the level-1 walk prefetches ahead instead of
    /// serializing its deep-level misses. `lower_bound` searches this
    /// first to narrow the main search to one sample window.
    top_eytzinger: Vec<u64>,
    /// Sorted sample rank of each `top_eytzinger` node (rank `r` samples
    /// entry `r * TOP_SAMPLE_INTERVAL`), same dummy-at-0 layout. Read only
    /// on `u64` ties and once to recover the final rank, so it stays out
    /// of the hot walk's cache footprint.
    top_ranks: Vec<u32>,
    /// Longest common prefix shared by every separator key, copied out of
    /// `key_data` so lookup-time classification never touches the big
    /// buffer. `key_prefixes` are taken after stripping this many bytes;
    /// `lower_bound` may only use them for keys that share this prefix and
    /// classifies all other keys against it up front.
    common_prefix: Vec<u8>,
}

/// Sampling stride of `SharedIndex::top_eytzinger`: 64 × 8B = 512B of top
/// array per 32KB of prefix array, and one window's prefixes span 8
/// adjacent cache lines.
const TOP_SAMPLE_INTERVAL: usize = 64;

/// How many tree levels ahead the Eytzinger walk prefetches. All
/// `2^PREFETCH_AHEAD` possible descendants of node `k` occupy the
/// contiguous node range starting at `k << PREFETCH_AHEAD` (one to two
/// cache lines at 3), so a prefetch issued `PREFETCH_AHEAD` iterations
/// early hides most of a DRAM miss behind the intervening comparisons.
const PREFETCH_AHEAD: usize = 3;

/// Hint the CPU to pull the cache line holding `p` toward L1.
///
/// Purely a performance hint — no observable behavior, and a no-op on
/// architectures without a stable prefetch mechanism and under Miri
/// (which cannot execute inline assembly). The `unsafe` blocks only
/// issue a prefetch instruction; they never dereference `p`, so there is
/// no safety condition on the pointer (prefetch of any address, valid or
/// not, is architecturally side-effect-free).
#[allow(unsafe_code)]
#[inline(always)]
fn prefetch_read(p: *const u64) {
    #[cfg(all(target_arch = "aarch64", not(miri)))]
    unsafe {
        std::arch::asm!(
            "prfm pldl1keep, [{addr}]",
            addr = in(reg) p,
            options(nostack, preserves_flags, readonly),
        );
    }
    #[cfg(all(target_arch = "x86_64", not(miri)))]
    unsafe {
        std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(p as *const i8);
    }
    #[cfg(any(miri, not(any(target_arch = "aarch64", target_arch = "x86_64"))))]
    // No-op fallback: `p` is deliberately unused here; the discard is the
    // documented behavior, not a silenced lint.
    let _ = p;
}

/// Big-endian `u64` of the first 8 bytes of `key`, zero-padded.
#[inline]
fn be_prefix(key: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    let n = key.len().min(8);
    buf[..n].copy_from_slice(&key[..n]);
    u64::from_be_bytes(buf)
}

/// Length of the longest common prefix of two byte slices.
fn lcp_len(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

/// In-order fill of the 1-based Eytzinger tree at node `k` from `sorted`,
/// consuming ranks through `next_rank`. Placing values in-order makes the
/// BFS-indexed tree a valid binary search tree over the sorted array while
/// `ranks` remembers each node's original position. Recursion depth is the
/// tree height (~log2 of the sample count).
fn fill_eytzinger(
    sorted: &[u64],
    eytzinger: &mut [u64],
    ranks: &mut [u32],
    next_rank: &mut usize,
    k: usize,
) {
    if k < eytzinger.len() {
        fill_eytzinger(sorted, eytzinger, ranks, next_rank, 2 * k);
        eytzinger[k] = sorted[*next_rank];
        ranks[k] = *next_rank as u32;
        *next_rank += 1;
        fill_eytzinger(sorted, eytzinger, ranks, next_rank, 2 * k + 1);
    }
}

impl SharedIndex {
    /// Assemble the index from its entry and key arrays, deriving everything
    /// the search needs: the set-wide common key prefix, the LCP-stripped
    /// `u64` prefix array, and the sampled top-level array. The only place
    /// the struct is constructed, so the derived arrays can never be out of
    /// sync with the entries. Requires `flat_entries` in sorted key order.
    fn from_parts(flat_entries: Vec<FlatIndexEntry>, key_data: Vec<u8>) -> Self {
        let entry_key =
            |e: &FlatIndexEntry| &key_data[e.key_offset as usize..][..e.key_len as usize];
        debug_assert!(
            flat_entries
                .windows(2)
                .all(|w| entry_key(&w[0]) <= entry_key(&w[1])),
            "flat_entries must be in sorted key order"
        );
        // Sorted order makes the set-wide longest common prefix the LCP of
        // the first and last keys, and guarantees every key in between
        // shares it (and is at least that long).
        let common_prefix: Vec<u8> = match (flat_entries.first(), flat_entries.last()) {
            (Some(first), Some(last)) => {
                let (first, last) = (entry_key(first), entry_key(last));
                first[..lcp_len(first, last)].to_vec()
            }
            _ => Vec::new(),
        };
        let lcp = common_prefix.len();
        let key_prefixes: Vec<u64> = flat_entries
            .iter()
            .map(|e| be_prefix(&entry_key(e)[lcp..]))
            .collect();
        let sampled: Vec<u64> = key_prefixes
            .iter()
            .copied()
            .step_by(TOP_SAMPLE_INTERVAL)
            .collect();
        // 1-based Eytzinger layout: slot 0 is a dummy so node arithmetic
        // (children of k at 2k/2k+1) stays branch-free. An empty index
        // allocates nothing.
        let (top_eytzinger, top_ranks) = if sampled.is_empty() {
            (Vec::new(), Vec::new())
        } else {
            let mut top_eytzinger = vec![0u64; sampled.len() + 1];
            let mut top_ranks = vec![0u32; sampled.len() + 1];
            let mut next_rank = 0usize;
            fill_eytzinger(
                &sampled,
                &mut top_eytzinger,
                &mut top_ranks,
                &mut next_rank,
                1,
            );
            debug_assert_eq!(next_rank, sampled.len());
            (top_eytzinger, top_ranks)
        };
        Self {
            flat_entries,
            key_data,
            key_prefixes,
            top_eytzinger,
            top_ranks,
            common_prefix,
        }
    }

    /// Build a flat index from a list of already-opened readers.
    ///
    /// Sorts readers by max_user_key (non-overlapping within a compacted snapshot),
    /// then extracts all data block entries into a single sorted array.
    /// After extraction, drops the raw partition index blocks from each reader.
    pub fn build<R: BlockReader>(readers: &mut [SstReader<R>]) -> brr_sstfile::Result<Self> {
        if readers.len() > u16::MAX as usize {
            return Err(Error::Format(format!(
                "too many SST files in one snapshot: {} (max {})",
                readers.len(),
                u16::MAX
            )));
        }

        readers.sort_by(|a, b| {
            let (_, max_a) = a.key_range();
            let (_, max_b) = b.key_range();
            max_a.cmp(max_b)
        });

        // Validate non-overlapping: each file's min key must be > the
        // previous file's max key. Overlapping files would cause
        // partition_point to resolve to the wrong file.
        for pair in readers.windows(2) {
            let (_, max_prev) = pair[0].key_range();
            let (min_next, _) = pair[1].key_range();
            if max_prev >= min_next {
                return Err(Error::Format(format!(
                    "overlapping SST files in snapshot: file ending at {:?} overlaps file starting at {:?}",
                    String::from_utf8_lossy(max_prev),
                    String::from_utf8_lossy(min_next),
                )));
            }
        }

        let mut flat_entries = Vec::new();
        let mut key_data = Vec::new();

        for (reader_idx, reader) in readers.iter_mut().enumerate() {
            let entries = reader.take_data_block_entries()?;
            // Pre-size to exactly this reader's contribution. `Vec`'s
            // power-of-two growth would otherwise retain up to ~2x slack for
            // the index's whole lifetime (hundreds of MB on a large snapshot).
            // `reserve_exact` allocates the minimum, so the buffers settle at
            // their final size with no slack — and without the realloc+copy a
            // grow-then-`shrink_to_fit` would pay on every build.
            let key_bytes: usize = entries.iter().map(|(key, _)| key.len()).sum();
            flat_entries.reserve_exact(entries.len());
            key_data.reserve_exact(key_bytes);
            for (key, handle) in entries {
                flat_entries.push(FlatIndexEntry::new(
                    key_data.len(),
                    key.len(),
                    reader_idx as u16,
                    handle,
                )?);
                key_data.extend_from_slice(&key);
            }
        }

        Ok(Self::from_parts(flat_entries, key_data))
    }

    /// True when entry `idx` sorts strictly before `key`
    /// (stripped-prefix comparison, tie-break on `Equal`).
    #[inline]
    fn entry_less(&self, idx: usize, key_prefix: u64, key: &[u8]) -> bool {
        match self.key_prefixes[idx].cmp(&key_prefix) {
            std::cmp::Ordering::Less => true,
            std::cmp::Ordering::Greater => false,
            std::cmp::Ordering::Equal => self.tie_entry_less(idx, key),
        }
    }

    /// Break an entry-vs-key comparison whose stripped `u64` prefixes tie.
    ///
    /// When either side's stripped tail fits inside the 8 compared bytes,
    /// the zero-padded equality forces the shorter tail to be a prefix of
    /// the longer one, so length order IS key order — decided from the
    /// already-loaded entry alone, skipping the dependent cold load into
    /// `key_data`. Exact-hit ties (a GET for a key that is itself a
    /// separator) land here on every lookup, so this is the common tie.
    /// Only ties where both tails exceed 8 bytes read the stored key.
    ///
    /// Caller must guarantee `key` starts with `common_prefix` (the
    /// `lower_bound` prologue does), which makes tail order equal full-key
    /// order.
    #[inline]
    fn tie_entry_less(&self, idx: usize, key: &[u8]) -> bool {
        let entry = &self.flat_entries[idx];
        let lcp = self.common_prefix.len();
        let entry_tail = entry.key_len as usize - lcp;
        let key_tail = key.len() - lcp;
        if entry_tail.min(key_tail) <= 8 {
            return entry_tail < key_tail;
        }
        self.entry_key(entry)[lcp..] < key[lcp..]
    }

    /// Index of the first entry whose separator key is `>= key` — the
    /// prefix-accelerated equivalent of
    /// `flat_entries.partition_point(|e| entry_key(e) < key)`.
    ///
    /// Two-level search: an Eytzinger walk over the sampled
    /// `top_eytzinger` tree (levels cache-resident, descendants prefetched
    /// ahead of the comparison) narrows the answer to one
    /// `TOP_SAMPLE_INTERVAL`-entry window of the main arrays, then the
    /// main search runs only on that window (a few adjacent cache lines)
    /// instead of scattering dependent probes across the whole index.
    /// Both levels compare `u64` prefixes taken after stripping the
    /// set-wide `common_prefix`; a prologue classifies keys that don't
    /// share it, so the stripped comparison is only ever applied to keys
    /// where it is valid.
    ///
    /// `#[inline]` because this sits on the warmest path of every `resolve*`
    /// call: inlining lets the compiler hoist `be_prefix(key)` out of the
    /// caller and elide bounds checks on the indexed prefix loads.
    #[inline]
    fn lower_bound(&self, key: &[u8]) -> usize {
        let n = self.flat_entries.len();

        // Stripped prefixes only order keys that share `common_prefix`;
        // classify everything else with one compare against the small
        // cache-resident copy. Every entry starts with the common prefix,
        // so a key whose first `min(len, lcp)` bytes differ from it sorts
        // entirely before or after the whole index.
        let lcp = self.common_prefix.len();
        if lcp > 0 {
            let head = &key[..key.len().min(lcp)];
            match head.cmp(&self.common_prefix[..head.len()]) {
                std::cmp::Ordering::Less => return 0,
                std::cmp::Ordering::Greater => return n,
                std::cmp::Ordering::Equal => {
                    if key.len() < lcp {
                        // `key` is a proper prefix of the common prefix and
                        // therefore sorts before every entry.
                        return 0;
                    }
                }
            }
        }
        let key_prefix = be_prefix(&key[lcp..]);

        // Level 1: Eytzinger walk over the sampled tree with the same
        // predicate as the main search ("sample sorts strictly before
        // key"), evaluated at the sampled positions. Going left (2k) means
        // "candidate answer, look for an earlier one"; going right (2k+1)
        // means "sample is less, answer is later". Descendants live at
        // known addresses before the comparison resolves, so prefetching
        // PREFETCH_AHEAD levels down overlaps the deep levels' cache
        // misses with the intervening comparisons.
        let m = self.top_eytzinger.len().saturating_sub(1);
        let mut k = 1usize;
        while k <= m {
            let pf = k << PREFETCH_AHEAD;
            if pf <= m {
                // All 2^PREFETCH_AHEAD possible descendants occupy the
                // contiguous node range [pf, pf + 2^PREFETCH_AHEAD); pull
                // its first and last cache line (the range may straddle
                // a line boundary).
                prefetch_read(&self.top_eytzinger[pf]);
                prefetch_read(&self.top_eytzinger[(pf + (1 << PREFETCH_AHEAD) - 1).min(m)]);
            }
            // On a tie the node's u64 already equals `key_prefix`, so go
            // straight to the tie-break `entry_less` would fall back to,
            // at the node's sampled entry position.
            let less = match self.top_eytzinger[k].cmp(&key_prefix) {
                std::cmp::Ordering::Less => true,
                std::cmp::Ordering::Greater => false,
                std::cmp::Ordering::Equal => {
                    self.tie_entry_less(self.top_ranks[k] as usize * TOP_SAMPLE_INTERVAL, key)
                }
            };
            k = 2 * k + usize::from(less);
        }
        // The walk's final position encodes its comparison history in
        // binary: bit 0 per right turn, appended low to high. The answer
        // node — the last one where the predicate was false — is recovered
        // by stripping the trailing right turns and the final left turn.
        // If every comparison went right, k becomes all-ones and the shift
        // yields 0: every sample is less than the key.
        let node = k >> (k.trailing_ones() + 1);
        let tlo = if node == 0 {
            m
        } else {
            self.top_ranks[node] as usize
        };

        // The predicate is monotone over entries and sample `tlo` is its first
        // false sample (or one past the end), so the partition point lies in
        // ((tlo-1)*K, tlo*K]. Widen by one entry on each side so boundary
        // reasoning can't produce a wrong window — the slack costs at most two
        // redundant probes.
        let (mut lo, mut hi) = (
            tlo.saturating_sub(1) * TOP_SAMPLE_INTERVAL,
            (tlo * TOP_SAMPLE_INTERVAL + 1).min(n),
        );

        // Level 2: the existing search, bounded to the sample window.
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.entry_less(mid, key_prefix, key) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    /// Number of data blocks in this index.
    pub(crate) fn num_blocks(&self) -> u32 {
        self.flat_entries.len() as u32
    }

    /// Resolve a single block by its flat index position.
    ///
    /// Returns the reader index and block handle for direct block access
    /// without key-based binary search. Returns `None` if `idx >= num_blocks()`.
    pub(crate) fn resolve_at(&self, idx: u32) -> Option<ResolvedBlock> {
        self.flat_entries
            .get(idx as usize)
            .map(|entry| ResolvedBlock {
                reader_idx: entry.reader_idx as usize,
                handle: entry.handle,
            })
    }

    /// Returns the approximate heap memory used by this index in bytes.
    ///
    /// Includes the flat entries vector, the key data buffer, the packed
    /// key-prefix array, the sampled top-level prefix array, and the
    /// common-prefix copy.
    pub fn heap_size(&self) -> usize {
        self.flat_entries.capacity() * std::mem::size_of::<FlatIndexEntry>()
            + self.key_data.capacity()
            + self.key_prefixes.capacity() * std::mem::size_of::<u64>()
            + self.top_eytzinger.capacity() * std::mem::size_of::<u64>()
            + self.top_ranks.capacity() * std::mem::size_of::<u32>()
            + self.common_prefix.capacity()
    }

    /// Extract the separator key for a flat index entry.
    #[inline]
    fn entry_key(&self, entry: &FlatIndexEntry) -> &[u8] {
        &self.key_data[entry.key_offset as usize..][..entry.key_len as usize]
    }

    /// Resolve a single key to its data block location.
    ///
    /// Single `partition_point` on pre-materialized separator keys.
    /// No I/O — returns the reader index and block handle.
    pub fn resolve(&self, key: &[u8]) -> Option<ResolvedBlock> {
        let idx = self.lower_bound(key);
        if idx >= self.flat_entries.len() {
            return None;
        }
        let entry = &self.flat_entries[idx];
        Some(ResolvedBlock {
            reader_idx: entry.reader_idx as usize,
            handle: entry.handle,
        })
    }

    /// Resolve all data blocks that may contain keys in `[start_key, end_key)`.
    ///
    /// Returns `ResolvedBlock` entries in index order (ascending by separator key).
    /// Each block is returned at most once.
    pub fn resolve_range(&self, start_key: &[u8], end_key: &[u8]) -> Vec<ResolvedBlock> {
        if self.flat_entries.is_empty() {
            return Vec::new();
        }

        // First block whose separator key >= start_key.
        let start_idx = self.lower_bound(start_key);

        // First block whose separator key >= end_key. That block may still
        // contain keys < end_key, so include it. Blocks beyond it cannot.
        let end_idx = self.lower_bound(end_key);

        let last = end_idx.min(self.flat_entries.len() - 1);

        // Empty when the range starts past the last block, or is inverted.
        (start_idx..=last)
            .map(|i| {
                let entry = &self.flat_entries[i];
                ResolvedBlock {
                    reader_idx: entry.reader_idx as usize,
                    handle: entry.handle,
                }
            })
            .collect()
    }

    /// Resolve multiple keys to their data block locations with deduplication.
    ///
    /// Returns groups of `(reader_idx, handle, Vec<(key_idx, key)>)` with
    /// block-level dedup. No I/O.
    #[allow(clippy::type_complexity)]
    pub fn resolve_multi<'a>(
        &self,
        keys: &[&'a [u8]],
    ) -> HashMap<(u16, u64), (usize, BlockHandle, Vec<(usize, &'a [u8])>)> {
        let mut groups: HashMap<(u16, u64), (usize, BlockHandle, Vec<(usize, &'a [u8])>)> =
            HashMap::with_capacity(keys.len());

        for (key_idx, key) in keys.iter().enumerate() {
            let idx = self.lower_bound(key);
            if idx >= self.flat_entries.len() {
                continue;
            }
            let entry = &self.flat_entries[idx];
            groups
                .entry((entry.reader_idx, entry.handle.offset))
                .or_insert_with(|| (entry.reader_idx as usize, entry.handle, Vec::new()))
                .2
                .push((key_idx, key));
        }

        groups
    }

    /// Returns an empty index (no entries).
    #[cfg(test)]
    pub(crate) fn empty() -> Self {
        Self::from_parts(Vec::new(), Vec::new())
    }

    /// Build a SharedIndex from raw entries without needing real SstReaders.
    #[cfg(test)]
    fn from_entries(entries: &[(&[u8], u16, BlockHandle)]) -> Self {
        let mut flat_entries = Vec::new();
        let mut key_data = Vec::new();
        for &(key, reader_idx, handle) in entries {
            let key_offset = key_data.len() as u32;
            let key_len = key.len() as u16;
            flat_entries.push(FlatIndexEntry {
                key_offset,
                key_len,
                reader_idx,
                handle,
            });
            key_data.extend_from_slice(key);
        }
        Self::from_parts(flat_entries, key_data)
    }
}

#[cfg(test)]
mod tests;
