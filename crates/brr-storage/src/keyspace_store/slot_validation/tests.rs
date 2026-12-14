use super::*;

fn sample(key: &[u8], file_id: u64) -> SampledKey<'_> {
    SampledKey { file_id, key }
}

/// Drive the production `validate_with_samples` path with a stub
/// `per_group` whose length equals the number of canonical slot groups
/// (the unsharded shape — `slot_ranges[i]` corresponds to canonical
/// ordinal `i`).
fn run_with_samples<'a>(
    keyspace: &str,
    per_group: &[Option<Vec<SampledKey<'a>>>],
    slot_ranges: &[(u16, u16)],
) -> Result<(), SlotValidationReport> {
    let num_slot_groups = slot_ranges.len() as u32;
    let slot_groups: Vec<VersionedSlotGroup> = slot_ranges
        .iter()
        .map(|(s, e)| VersionedSlotGroup::new(*s, *e, vec![]))
        .collect();
    validate_with_samples(
        keyspace,
        "test-version",
        num_slot_groups,
        &slot_groups,
        per_group,
    )
}

fn slot_for_prefixed(keyspace: &str, key: &[u8]) -> u16 {
    let mut buf = Vec::with_capacity(keyspace.len() + 1 + key.len());
    buf.extend_from_slice(keyspace.as_bytes());
    buf.push(b':');
    buf.extend_from_slice(key);
    compute_slot(&buf)
}

/// Find a small storage_key whose computed slot falls inside [start, end].
/// Picks the midpoint, so ranges wider than two slots exercise an interior
/// slot rather than an endpoint (the boundary tests cover the edges).
fn key_in_range(keyspace: &str, start: u16, end: u16) -> Vec<u8> {
    assert!(start <= end, "empty range [{start}, {end}]");
    key_with_exact_slot(keyspace, start + (end - start) / 2)
}

/// Bitwise CRC16-XMODEM (poly 0x1021, init 0, no reflection, no xorout), the
/// checksum Valkey's hash slot is taken from.
fn crc16_xmodem(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for &byte in data {
        crc ^= u16::from(byte) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x1021
            } else {
                crc << 1
            };
        }
    }
    crc
}

/// Build a storage_key whose computed slot equals `target`, by construction.
///
/// The key is `k` plus two bytes chosen to force the CRC. Appending 16 bits
/// `x` to a message whose CRC is `c` yields `(c ^ x) * X^16 mod G`, and
/// multiplying by `X^16` is invertible mod G, so `x = c ^ (target * X^-16)`
/// gives CRC `target` exactly (and so slot `target`, since `target < 16384`).
/// A brute-force search needs ~16k hashes per key, which is slow natively and
/// impractical under Miri. The forced bytes cannot form a non-empty `{tag}`
/// span, so the whole key is hashed, as the CRC math assumes.
fn key_with_exact_slot(keyspace: &str, target: u16) -> Vec<u8> {
    assert!(u32::from(target) < HASH_SLOT_COUNT);
    // Multiply by X^-1 sixteen times. Dividing by X is a right shift once the
    // value is even; an odd value first adds G (whose constant term clears bit
    // 0), and G's X^16 term shifts down into bit 15.
    let mut unshifted = target;
    for _ in 0..16 {
        unshifted = if unshifted & 1 != 0 {
            ((unshifted ^ 0x1021) >> 1) | 0x8000
        } else {
            unshifted >> 1
        };
    }
    let mut prefix = format!("{keyspace}:k").into_bytes();
    let forced = crc16_xmodem(&prefix) ^ unshifted;
    prefix.extend_from_slice(&forced.to_be_bytes());
    let key = prefix[keyspace.len() + 1..].to_vec();
    assert_eq!(
        slot_for_prefixed(keyspace, &key),
        target,
        "CRC forcing produced the wrong slot"
    );
    key
}

#[test]
#[cfg_attr(
    miri,
    ignore = "16,384 slots; the per-call assert covers the slots tests use"
)]
fn key_with_exact_slot_reaches_every_slot() {
    for slot in 0..HASH_SLOT_COUNT {
        key_with_exact_slot("ks", u16::try_from(slot).unwrap());
    }
}

#[test]
fn slot_range_rejects_inverted_and_out_of_bounds() {
    assert!(SlotRange::try_new(100, 50).is_err());
    assert!(SlotRange::try_new(0, 16384).is_err());
    let ok = SlotRange::try_new(0, 16383).unwrap();
    assert!(ok.contains(0));
    assert!(ok.contains(16383));
    assert!(!ok.contains(16384u16));
}

#[test]
fn slot_mismatch_new_returns_none_for_in_range_slot() {
    let range = SlotRange::try_new(0, 4095).unwrap();
    // 100 is in range — must not produce a mismatch.
    let none = SlotMismatch::new(0, range, 1, vec![1, 2, 3], 100);
    assert!(none.is_none());
    // 5000 is out of range — produces a mismatch.
    let some = SlotMismatch::new(0, range, 1, vec![1, 2, 3], 5000);
    assert!(some.is_some());
}

#[test]
fn prefix_reconstruction_uses_keyspace_colon_storage_key() {
    // The storage_key b"abc" in keyspace "users" must hash like "users:abc".
    let direct = compute_slot(b"users:abc");
    let via_helper = slot_for_prefixed("users", b"abc");
    assert_eq!(direct, via_helper);
}

#[test]
fn valid_keys_pass() {
    // 4 slot groups → 4096 slots each.
    let slot_ranges = vec![(0, 4095), (4096, 8191), (8192, 12287), (12288, 16383)];
    let keys: Vec<Vec<u8>> = slot_ranges
        .iter()
        .map(|&(s, e)| key_in_range("ks", s, e))
        .collect();
    let per_group: Vec<Option<Vec<SampledKey<'_>>>> =
        keys.iter().map(|k| Some(vec![sample(k, 1)])).collect();
    run_with_samples("ks", &per_group, &slot_ranges).expect("should pass");
}

#[test]
fn out_of_range_min_fails() {
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    // Pick a key that hashes into group 0's range but place it under group 1.
    let key = key_in_range("ks", 0, 8191);
    let per_group = vec![None, Some(vec![sample(&key, 7)])];
    let err = run_with_samples("ks", &per_group, &slot_ranges).unwrap_err();
    assert_eq!(err.mismatches().len(), 1);
    assert_eq!(err.mismatches()[0].group_idx(), 1);
    assert_eq!(err.mismatches()[0].file_id(), 7);
    assert!(err.mismatches()[0].computed_slot() <= 8191);
}

#[test]
fn mismatches_batched_in_one_report() {
    // Two groups; in each group plant one bad key plus one good key.
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    let g0_good = key_in_range("ks", 0, 8191);
    let g0_bad = key_in_range("ks", 8192, 16383);
    let g1_good = key_in_range("ks", 8192, 16383);
    let g1_bad = key_in_range("ks", 0, 8191);

    let per_group = vec![
        Some(vec![sample(&g0_good, 1), sample(&g0_bad, 2)]),
        Some(vec![sample(&g1_good, 3), sample(&g1_bad, 4)]),
    ];
    let err = run_with_samples("ks", &per_group, &slot_ranges).unwrap_err();
    assert_eq!(err.mismatches().len(), 2);
    assert_eq!(err.mismatches()[0].group_idx(), 0);
    assert_eq!(err.mismatches()[0].file_id(), 2);
    assert_eq!(err.mismatches()[1].group_idx(), 1);
    assert_eq!(err.mismatches()[1].file_id(), 4);
}

#[test]
fn empty_slot_group_skipped() {
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    let key = key_in_range("ks", 8192, 16383);
    let per_group = vec![None, Some(vec![sample(&key, 1)])];
    run_with_samples("ks", &per_group, &slot_ranges).expect("none entry should be skipped");
}

#[test]
fn binary_keys_supported() {
    // Pick a base UTF-8 key that hashes into group 0, then verify the
    // function doesn't choke on non-UTF-8 storage_keys at all.
    let slot_ranges = vec![(0, 16383)];
    let binary_key = vec![0x00u8, 0xff, 0x80, b'k'];
    let per_group = vec![Some(vec![sample(&binary_key, 1)])];
    // Single group covers all slots — this trivially passes for any slot.
    run_with_samples("ks", &per_group, &slot_ranges).expect("binary keys ok");
}

#[test]
fn report_display_includes_first_mismatches() {
    let slot_ranges = vec![(0, 8191)];
    let bad = key_in_range("ks", 8192, 16383);
    let per_group = vec![Some(vec![sample(&bad, 99)])];
    let err = run_with_samples("ks", &per_group, &slot_ranges).unwrap_err();
    let s = err.to_string();
    assert!(s.contains("slot-routing validation failed"));
    assert!(s.contains("file_id=99"));
    assert!(s.contains("group=0"));
}

/// A slot exactly equal to `start_slot` falls inside the inclusive range
/// and must not produce a mismatch.
#[test]
fn slot_at_start_boundary_passes() {
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    let key = key_with_exact_slot("ks", 8192);
    let per_group = vec![None, Some(vec![sample(&key, 1)])];
    run_with_samples("ks", &per_group, &slot_ranges).expect("slot == start_slot is in range");
}

/// A slot exactly equal to `end_slot` is in range and must not fail.
#[test]
fn slot_at_end_boundary_passes() {
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    let key = key_with_exact_slot("ks", 8191);
    let per_group = vec![Some(vec![sample(&key, 1)]), None];
    run_with_samples("ks", &per_group, &slot_ranges).expect("slot == end_slot is in range");
}

/// A slot one below `start_slot` must be rejected.
#[test]
fn slot_one_below_start_fails() {
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    let key = key_with_exact_slot("ks", 8191);
    // Place under group 1 [8192, 16383]; the slot is 8191 (one below start).
    let per_group = vec![None, Some(vec![sample(&key, 7)])];
    let err = run_with_samples("ks", &per_group, &slot_ranges).unwrap_err();
    assert_eq!(err.mismatches().len(), 1);
    assert_eq!(err.mismatches()[0].computed_slot(), 8191);
}

/// A slot one above `end_slot` must be rejected.
#[test]
fn slot_one_above_end_fails() {
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    let key = key_with_exact_slot("ks", 8192);
    // Place under group 0 [0, 8191]; the slot is 8192 (one above end).
    let per_group = vec![Some(vec![sample(&key, 7)]), None];
    let err = run_with_samples("ks", &per_group, &slot_ranges).unwrap_err();
    assert_eq!(err.mismatches().len(), 1);
    assert_eq!(err.mismatches()[0].computed_slot(), 8192);
}

/// Asymmetric mismatch: the min sample is in-range but the max sample
/// is out-of-range. A regression that hashed only `min_user_key` would
/// pass every other test in this file because every misroute test
/// plants both bounds in the same wrong range.
#[test]
fn asymmetric_max_out_of_range_fails() {
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    let in_range_min = key_with_exact_slot("ks", 4000); // group 0
    let out_of_range_max = key_with_exact_slot("ks", 9000); // group 1, but listed under group 0
    let per_group = vec![
        Some(vec![sample(&in_range_min, 1), sample(&out_of_range_max, 1)]),
        None,
    ];
    let err = run_with_samples("ks", &per_group, &slot_ranges).unwrap_err();
    assert_eq!(err.mismatches().len(), 1);
    assert_eq!(err.mismatches()[0].computed_slot(), 9000);
}

/// A keyspace name containing `{...}` makes every key in that keyspace
/// share the same hash tag, so all routing keys hash to the same slot.
/// The validator must mirror `compute_slot`'s hash-tag handling instead
/// of stripping or special-casing it.
#[test]
fn brace_in_keyspace_name_uses_hash_tag() {
    let keyspace = "{vk}";
    // The hash tag is "vk" — every storage_key under this keyspace
    // hashes to the same slot.
    let pinned_slot = compute_slot(b"vk");
    let direct = compute_slot(b"{vk}:abc");
    assert_eq!(direct, pinned_slot);
    assert_eq!(slot_for_prefixed(keyspace, b"abc"), pinned_slot);

    // Wrap that pinned slot in a one-group manifest sized to include it.
    let slot_ranges = vec![(pinned_slot, pinned_slot)];
    let per_group = vec![Some(vec![
        sample(b"abc", 1),
        sample(b"another-storage-key", 2),
    ])];
    run_with_samples(keyspace, &per_group, &slot_ranges)
        .expect("hash-tagged keyspace: all keys collapse to one slot");
}

/// Drive `validate_with_samples` directly against a sharded shape
/// (`slot_groups.len() < num_slot_groups`). The mismatch report must
/// reference the canonical group_idx (3 in this fixture), not the
/// slice-relative index 1.
#[test]
fn validate_uses_canonical_group_idx_in_sharded_view() {
    // 4-group manifest, replica owns canonical groups 2 and 3.
    let group_2 = (8192u16, 12287u16);
    let group_3 = (12288u16, 16383u16);
    let slot_groups = vec![
        VersionedSlotGroup::new(group_2.0, group_2.1, vec![]),
        VersionedSlotGroup::new(group_3.0, group_3.1, vec![]),
    ];

    // engine_snapshot.file_bounds_per_group() is sized
    // num_slot_groups (4) with samples only at canonical indices 2 and 3.
    let g2_key = key_in_range("ks", group_2.0, group_2.1);
    let g3_misrouted = key_in_range("ks", group_2.0, group_2.1); // hashes to group 2
    let per_group = vec![
        None,
        None,
        Some(vec![sample(&g2_key, 1)]),
        Some(vec![sample(&g3_misrouted, 7)]),
    ];

    let err = validate_with_samples("ks", "v1", 4, &slot_groups, &per_group)
        .expect_err("misroute under canonical group 3 must be caught");
    assert_eq!(err.mismatches().len(), 1);
    assert_eq!(
        err.mismatches()[0].group_idx(),
        3,
        "must report canonical group_idx 3, not slice index 1",
    );
    assert_eq!(err.mismatches()[0].file_id(), 7);
}

/// `per_group` shorter than `num_slot_groups` is a caller contract
/// violation. The validator must (1) return `Err` carrying a
/// shape-error report so the manifest is rejected — silently
/// returning `Ok` on out-of-bounds groups defeats the purpose of the
/// feature — and (2) surface the count of affected groups on the
/// report itself via `shape_skipped_groups`, so callers can
/// distinguish "one stray group" from "every group".
#[test]
fn shape_mismatch_rejects_manifest_and_counts_per_group() {
    // 4-group manifest, replica owns canonical groups 2 and 3 —
    // both out of bounds for a per_group sized 2.
    let group_2 = (8192u16, 12287u16);
    let group_3 = (12288u16, 16383u16);
    let slot_groups = vec![
        VersionedSlotGroup::new(group_2.0, group_2.1, vec![]),
        VersionedSlotGroup::new(group_3.0, group_3.1, vec![]),
    ];
    let per_group: Vec<Option<Vec<SampledKey<'_>>>> = vec![None, None];
    let report = validate_with_samples("shape_test_ks", "v1", 4, &slot_groups, &per_group)
        .expect_err("shape error must reject the manifest");

    assert!(report.is_shape_error(), "expected shape-error report");
    assert!(report.shape_message().is_some());
    assert!(report.mismatches().is_empty());
    // The per-affected-group count moved off a metric counter onto
    // the report itself when the per-validation metrics were retired
    // (`docs/specs/slot-routing-validation.md#failure-handling`).
    // It still has to distinguish 2 affected groups from 1.
    //
    // The shape-only branch returns a single bundled message rather
    // than the mismatch-variant accessor, so we assert via the
    // message substring instead.
    let msg = report.shape_message().unwrap();
    assert!(
        msg.contains("2 owned slot group"),
        "shape message must surface affected-group count: {msg}",
    );
}

/// An owned slot group with `Some(vec![])` (snapshot present but no
/// sample keys) is a contract violation: every SST should contribute
/// at least min_user_key. Must be treated as a shape error and
/// reject the manifest.
#[test]
fn empty_sample_vec_for_owned_group_is_shape_error() {
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    let in_range = key_in_range("ks", 0, 8191);
    // Group 1 is owned (Some) but reports zero samples.
    let per_group = vec![Some(vec![sample(&in_range, 1)]), Some(vec![])];
    let err = run_with_samples("ks", &per_group, &slot_ranges).unwrap_err();
    assert!(err.is_shape_error(), "expected shape-error report");
}

/// Mixed state: one owned group produces a real mismatch while
/// another owned group hits a shape error. The report is a
/// `Mismatches` variant (so callers see the actionable mismatch) but
/// `shape_skipped_groups()` exposes the partial-skip context that
/// would otherwise be invisible to anyone branching only on
/// `is_shape_error()`. Display surfaces the count too, so operator
/// logs aren't misleading about completeness.
#[test]
fn mixed_mismatch_and_shape_skip_exposes_skip_count() {
    // 2-group manifest. Group 0 owned with a misrouted key; group 1
    // owned but reports zero samples (shape error).
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    let misrouted = key_in_range("ks", 8192, 16383); // slot in group 1's range
    let per_group = vec![
        Some(vec![sample(&misrouted, 7)]), // under group 0 → mismatch
        Some(vec![]),                      // owned but empty → shape error
    ];
    let err = run_with_samples("ks", &per_group, &slot_ranges).unwrap_err();

    assert!(
        !err.is_shape_error(),
        "with a real mismatch, the report stays in the Mismatches variant",
    );
    assert_eq!(err.mismatches().len(), 1);
    assert_eq!(err.mismatches()[0].file_id(), 7);
    assert_eq!(
        err.shape_skipped_groups(),
        1,
        "skip count must surface so callers know the mismatch list is incomplete",
    );
    let s = err.to_string();
    assert!(
        s.contains("shape_skipped_groups=1"),
        "Display must mention skip count when non-zero: {s}",
    );
}

/// On a pure-mismatch report (no shape skips), `shape_skipped_groups`
/// is zero and Display omits the field entirely — operator logs
/// shouldn't be cluttered with `shape_skipped_groups=0`.
#[test]
fn pure_mismatch_report_omits_skip_count_in_display() {
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    let bad = key_in_range("ks", 0, 8191);
    let per_group = vec![None, Some(vec![sample(&bad, 1)])];
    let err = run_with_samples("ks", &per_group, &slot_ranges).unwrap_err();
    assert_eq!(err.shape_skipped_groups(), 0);
    let s = err.to_string();
    assert!(
        !s.contains("shape_skipped_groups"),
        "zero skip count should not appear in Display: {s}",
    );
}

/// Invalid `num_slot_groups` would panic in `slot_to_group`. The
/// validator must convert that to a shape-error rejection so the
/// reconciler task survives.
#[test]
fn invalid_num_slot_groups_returns_shape_error() {
    let slot_groups = vec![VersionedSlotGroup::new(0, 16383, vec![])];
    let per_group: Vec<Option<Vec<SampledKey<'_>>>> = vec![None];
    // 3 is not a power of two.
    let err = validate_with_samples("ks", "v1", 3, &slot_groups, &per_group)
        .expect_err("non-power-of-two num_slot_groups must reject");
    assert!(err.is_shape_error());
    // 0 is in range but not a power of two.
    let err = validate_with_samples("ks", "v1", 0, &slot_groups, &per_group)
        .expect_err("zero num_slot_groups must reject");
    assert!(err.is_shape_error());
}

/// An inverted manifest range (`start_slot > end_slot`) is a manifest
/// bug; the validator must surface it as a shape error rather than
/// judging samples against silently-broken bounds.
#[test]
fn inverted_manifest_range_is_shape_error() {
    let slot_groups = vec![
        VersionedSlotGroup::new(0, 8191, vec![]),
        VersionedSlotGroup::new(16383, 8192, vec![]), // inverted
    ];
    let per_group: Vec<Option<Vec<SampledKey<'_>>>> = vec![None, None];
    let err = validate_with_samples("ks", "v1", 2, &slot_groups, &per_group)
        .expect_err("inverted range must reject");
    assert!(err.is_shape_error());
}

/// Display truncates after five mismatches but `mismatches()` keeps all.
/// A regression that, e.g., bumped the `take(5)` to `take(50)` would
/// pass the existing tests; this one pins the contract.
#[test]
fn display_truncates_at_first_five_but_keeps_all_in_report() {
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    let bad = key_in_range("ks", 0, 8191);
    let samples: Vec<SampledKey<'_>> = (0u64..7).map(|i| sample(&bad, i)).collect();
    // Place all under group 1 (8192..=16383) — every key hashes into
    // group 0's range, so all 7 should be reported.
    let per_group = vec![None, Some(samples)];
    let err = run_with_samples("ks", &per_group, &slot_ranges).unwrap_err();
    assert_eq!(err.mismatches().len(), 7);

    let s = err.to_string();
    assert!(s.contains("total_mismatches=7"), "missing count: {s}");
    let group_count = s.matches("group=").count();
    assert_eq!(
        group_count, 5,
        "Display must show exactly 5 group= entries: {s}",
    );
    assert!(s.contains("first_5=["), "missing label: {s}");
}

/// Counter subscriber used by the per-mismatch logging tests; counts
/// every WARN-level event delivered to the active subscriber.
struct WarnCounter(std::sync::atomic::AtomicUsize);

impl tracing::Subscriber for WarnCounter {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, e: &tracing::Event<'_>) {
        if *e.metadata().level() == tracing::Level::WARN {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

fn fixed_mismatch(file_id: u64) -> SlotMismatch {
    SlotMismatch::new(
        0,
        SlotRange::try_new(0, 4095).unwrap(),
        file_id,
        vec![0xab, 0xcd],
        9000,
    )
    .expect("9000 is outside [0, 4095]")
}

/// `log_mismatches` emits one `tracing::warn!` per mismatch when the
/// total is at or below `MISMATCH_LOG_CAP`. Pins the per-mismatch
/// contract for sub-cap counts.
#[test]
fn log_mismatches_emits_one_warn_per_entry_under_cap() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let counter = Arc::new(WarnCounter(AtomicUsize::new(0)));
    let mismatches: Vec<SlotMismatch> = (0u64..7).map(fixed_mismatch).collect();
    let report = SlotValidationReport::from_mismatches("ks", "v1", mismatches, 0)
        .expect("non-empty mismatches yield a report");

    tracing::subscriber::with_default(Arc::clone(&counter), || {
        log_mismatches(&report);
    });
    assert_eq!(counter.0.load(Ordering::Relaxed), 7);
}

/// When mismatches exceed `MISMATCH_LOG_CAP`, individual warns are
/// capped at `MISMATCH_LOG_CAP` plus exactly one summary warn —
/// `MISMATCH_LOG_CAP + 1` events total, regardless of how many
/// mismatches the report carries.
#[test]
fn log_mismatches_caps_individual_warns_and_emits_summary() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let counter = Arc::new(WarnCounter(AtomicUsize::new(0)));
    let total = MISMATCH_LOG_CAP + 5;
    let mismatches: Vec<SlotMismatch> = (0u64..total as u64).map(fixed_mismatch).collect();
    let report = SlotValidationReport::from_mismatches("ks", "v1", mismatches, 0)
        .expect("non-empty mismatches yield a report");

    tracing::subscriber::with_default(Arc::clone(&counter), || {
        log_mismatches(&report);
    });
    assert_eq!(
        counter.0.load(Ordering::Relaxed),
        MISMATCH_LOG_CAP + 1,
        "expected {MISMATCH_LOG_CAP} per-mismatch warns plus exactly 1 summary",
    );
}

fn file_bounds<'a>(file_id: u64, min: &'a [u8], max: &'a [u8]) -> FileBounds<'a> {
    FileBounds {
        file_id,
        min_user_key: min,
        max_user_key: max,
    }
}

fn run_with_file_bounds<'a>(
    keyspace: &str,
    per_group: &[Option<Vec<FileBounds<'a>>>],
    slot_ranges: &[(u16, u16)],
) -> Result<(), SlotValidationReport> {
    let num_slot_groups = slot_ranges.len() as u32;
    let slot_groups: Vec<VersionedSlotGroup> = slot_ranges
        .iter()
        .map(|(s, e)| VersionedSlotGroup::new(*s, *e, vec![]))
        .collect();
    validate_with_file_bounds(
        keyspace,
        "test-version",
        num_slot_groups,
        &slot_groups,
        per_group,
    )
}

/// Sanity: in-range bounds pass validation when fed through the
/// file-bounds entry point. Mirrors the SampledKey-driven happy path.
#[test]
fn file_bounds_in_range_passes() {
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    let k0_min = key_in_range("ks", 0, 8191);
    let k0_max = key_in_range("ks", 0, 8191);
    let k1_min = key_in_range("ks", 8192, 16383);
    let k1_max = key_in_range("ks", 8192, 16383);
    let per_group = vec![
        Some(vec![file_bounds(1, &k0_min, &k0_max)]),
        Some(vec![file_bounds(2, &k1_min, &k1_max)]),
    ];
    run_with_file_bounds("ks", &per_group, &slot_ranges).expect("in-range bounds must pass");
}

/// Spec contract: a degenerate single-key file (`min == max`) must
/// contribute exactly one sample, not two. A regression that hashed
/// max separately would produce 2 mismatches for the same file here.
#[test]
fn file_bounds_single_key_file_yields_exactly_one_mismatch() {
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    // Place a key that belongs in group 0 under group 1 — both bounds
    // (which are equal) are misrouted, but dedup must collapse them.
    let key = key_in_range("ks", 0, 8191);
    let per_group = vec![None, Some(vec![file_bounds(7, &key, &key)])];
    let err = run_with_file_bounds("ks", &per_group, &slot_ranges).unwrap_err();
    assert_eq!(
        err.mismatches().len(),
        1,
        "single-key file must produce one mismatch, not two: {:?}",
        err.mismatches(),
    );
    assert_eq!(err.mismatches()[0].file_id(), 7);
}

/// File bounds with distinct min and max are expanded into two
/// independent samples; one-side misroute produces exactly one
/// mismatch on the offending side.
#[test]
fn file_bounds_distinct_min_and_max_are_separate_samples() {
    let slot_ranges = vec![(0, 8191), (8192, 16383)];
    let in_range = key_with_exact_slot("ks", 4000); // group 0
    let out_of_range = key_with_exact_slot("ks", 9000); // group 1
                                                        // Place under group 0: min hits, max misses.
    let per_group = vec![Some(vec![file_bounds(1, &in_range, &out_of_range)]), None];
    let err = run_with_file_bounds("ks", &per_group, &slot_ranges).unwrap_err();
    assert_eq!(err.mismatches().len(), 1);
    assert_eq!(err.mismatches()[0].computed_slot(), 9000);
}

/// Empty user-key is valid data, not a shape error. It hashes as
/// `compute_slot("keyspace:")` — a well-defined slot under the
/// producer's contract — and must validate against the advertised
/// range like any other sample. Real-world example: the
/// `search_autocomplete_*_prefix_probabilities` keyspaces store a row
/// for the empty prefix (the unconditional distribution), so the SST
/// containing that row has `min_user_key == b""`.
#[test]
fn empty_user_key_validates_when_routed_correctly() {
    // 4 groups of 4096 slots each. Place an empty-key sample in the
    // group that owns `compute_slot("ks:")`.
    let slot_ranges = vec![(0u16, 4095u16), (4096, 8191), (8192, 12287), (12288, 16383)];
    let empty_slot = slot_for_prefixed("ks", b"");
    let owning_group = (empty_slot as usize) / 4096;
    let mut per_group: Vec<Option<Vec<SampledKey<'_>>>> = vec![None, None, None, None];
    per_group[owning_group] = Some(vec![sample(b"", 1)]);
    run_with_samples("ks", &per_group, &slot_ranges)
        .expect("empty key in its owning slot group must validate");
}

/// Empty user-key misrouted to a different slot group must produce a
/// real mismatch. Regression test for the original "all empty keys
/// hash to the same arbitrary slot, so the check is meaningless"
/// rationale: the slot is `compute_slot("keyspace:")`, deterministic
/// and meaningful — if the SST is registered under a group that
/// doesn't cover that slot, the validator must reject.
#[test]
fn empty_user_key_misrouted_produces_mismatch() {
    let slot_ranges = vec![(0u16, 4095u16), (4096, 8191), (8192, 12287), (12288, 16383)];
    let empty_slot = slot_for_prefixed("ks", b"");
    let owning_group = (empty_slot as usize) / 4096;
    let wrong_group = (owning_group + 1) % 4;
    let mut per_group: Vec<Option<Vec<SampledKey<'_>>>> = vec![None, None, None, None];
    per_group[wrong_group] = Some(vec![sample(b"", 42)]);
    let err = run_with_samples("ks", &per_group, &slot_ranges).unwrap_err();
    assert_eq!(err.mismatches().len(), 1);
    assert_eq!(err.mismatches()[0].file_id(), 42);
    assert_eq!(err.mismatches()[0].computed_slot(), empty_slot);
}

/// File-bounds entry point: an SST whose `min_user_key` is empty
/// validates when the SST sits in a group that covers both the empty
/// key's slot and the max key's slot. Mirrors the layout produced by
/// `search_autocomplete_*_prefix_probabilities` keyspaces.
#[test]
fn file_bounds_empty_min_user_key_validates_when_routed_correctly() {
    // Single all-slots group: any max key lands in-range, and the
    // empty key's slot is also in-range.
    let slot_ranges = vec![(0, 16383)];
    let max = key_in_range("ks", 0, 16383);
    let per_group = vec![Some(vec![file_bounds(1, b"", &max)])];
    run_with_file_bounds("ks", &per_group, &slot_ranges)
        .expect("empty min_user_key in a single all-slots group must validate");
}

/// A storage_key containing `{...}` must hash by its inner bytes (per
/// Valkey hash-tag rules); the validator delegates to `compute_slot`.
#[test]
fn hash_tag_in_storage_key_uses_inner_bytes() {
    // Direct: routing key "vk:{user42}:posts" has tag "user42".
    let direct = compute_slot(b"vk:{user42}:posts");
    let via_helper = slot_for_prefixed("vk", b"{user42}:posts");
    assert_eq!(direct, via_helper);

    // Two storage_keys with the same hash tag must collapse to the
    // same slot — the property cluster clients rely on for multi-key
    // commands.
    assert_eq!(
        slot_for_prefixed("vk", b"{user42}:posts"),
        slot_for_prefixed("vk", b"{user42}:profile"),
    );
}

/// Edge cases in hash-tag parsing — `{` alone, `{}`, `{}{}` — must
/// all delegate to `compute_slot` and not panic or special-case.
#[test]
fn malformed_hash_tag_storage_keys() {
    // Lone `{`: no closing brace, hashes the full key.
    let lone_open = slot_for_prefixed("vk", b"{nokey");
    assert_eq!(lone_open, compute_slot(b"vk:{nokey"));

    // Empty `{}`: per Valkey spec, hashes the full key (empty tag is a no-op).
    let empty = slot_for_prefixed("vk", b"{}suffix");
    assert_eq!(empty, compute_slot(b"vk:{}suffix"));

    // `{}{}foo`: only the first `{` is examined; its `{}` is empty so
    // `extract_hash_tag` returns the whole key. Trailing `{...}` is
    // not retried.
    let multi = slot_for_prefixed("vk", b"{}{}foo");
    assert_eq!(multi, compute_slot(b"vk:{}{}foo"));
}

/// Cross-language parity oracle. Pinned `(keyspace, key, num_slot_groups)`
/// inputs map to hard-coded `(slot, slot_group_id)` outputs derived
/// from an external oracle: `redis-cli CLUSTER KEYSLOT <hash-tag>` for
/// the slot, then `min(slot / (16384 / n), n - 1)` for the group. The
/// expected values do NOT reuse `compute_slot` / `slot_to_group`, so a
/// regression in either function fails this test even if both sides of
/// the assertion would otherwise drift together. Producer-side parity
/// (Scala `BrrWriter.computeSlotGroupId`) is covered by a parallel
/// corpus in `producer-scala/.../BrrSlotGroupIdParityTest.scala`;
/// update both files in lockstep, never one without the other.
#[test]
fn cross_language_parity_corpus() {
    // (keyspace, storage_key, num_slot_groups, expected_slot, expected_group_id)
    //
    // Slots verified against `redis-cli CLUSTER KEYSLOT` for the
    // hash-tagged portion of each prefixed key. Groups computed by
    // hand using floor division with last-group remainder absorption.
    let cases: &[(&str, &[u8], u32, u16, usize)] = &[
        // Plain ASCII key, single group → always 0.
        ("users", b"alice", 1, 6929, 0),
        // Plain ASCII key with 64 groups: 6929 / 256 = 27.
        ("users", b"alice", 64, 6929, 27),
        // Hash-tag in storage key: slot is computed over "user42" only,
        // so `:profile` and `:settings` collapse to the same group.
        // 14710 / 1024 = 14.
        ("posts", b"{user42}:profile", 16, 14710, 14),
        ("posts", b"{user42}:settings", 16, 14710, 14),
        // Empty storage_key still hashes "posts:" (no hash tag → whole key).
        // 11979 / 4096 = 2.
        ("posts", b"", 4, 11979, 2),
        // Hash-tag in keyspace name collapses every key in that
        // keyspace to a single slot (hashes "vk"). 16178 / 64 = 252.
        ("{vk}", b"a", 256, 16178, 252),
        ("{vk}", b"b", 256, 16178, 252),
        // Non-UTF-8 binary bytes are valid keys. 12351 / 2048 = 6.
        ("ks", &[0x00, 0xff, 0x80, b'k'], 8, 12351, 6),
    ];
    for &(ks, key, n, expected_slot, expected_group) in cases {
        let mut buf = Vec::with_capacity(ks.len() + 1 + key.len());
        buf.extend_from_slice(ks.as_bytes());
        buf.push(b':');
        buf.extend_from_slice(key);
        let slot = compute_slot(&buf);
        assert_eq!(
            slot, expected_slot,
            "slot drift: ks={ks:?} key={key:?} computed={slot} expected={expected_slot}",
        );
        let group = slot_to_group(u32::from(slot), n);
        assert_eq!(
            group, expected_group,
            "group drift: ks={ks:?} key={key:?} n={n} computed={group} expected={expected_group}",
        );
    }
}
