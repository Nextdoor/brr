//! Open-time validation that SST contents route to the slot range the
//! manifest advertises for them.
//!
//! Sits between "indices loaded into memory" and "snapshot published to
//! data-plane workers". Each sampled key is reconstructed into the prefixed
//! routing form `keyspace:storage_key` (matching what the producer hashes —
//! see `producer-scala/.../HashSlot.scala`'s `routingKey`), hashed with
//! `compute_slot`, and checked against the `(start_slot, end_slot)` of the
//! slot group the SST belongs to. Mismatches across all SSTs are batched
//! into a single `SlotValidationReport`; any failure rejects the manifest
//! update via `UpdateError::SlotRouting`. The previous published snapshot
//! keeps running and the reconciler retries on the next poll.

use std::fmt;

use brr_protocol::compute_slot;
use brr_sstdb::{FileBounds, SampledKey};

use crate::engine::KeyspaceEngineSnapshot;
use crate::manifest::keyspace::{is_valid_slot_group_count, slot_to_group, HASH_SLOT_COUNT};
use crate::manifest::{VersionedFileSet, VersionedSlotGroup};

/// Inclusive slot range advertised by a slot group. Constructed only via
/// `try_new`, which rejects inverted (`start > end`) and out-of-bounds
/// (`end >= HASH_SLOT_COUNT`) ranges so a malformed manifest entry can't
/// silently pass the contains-check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SlotRange {
    start: u16,
    end: u16,
}

impl SlotRange {
    pub(crate) fn try_new(start: u16, end: u16) -> Result<Self, &'static str> {
        if start > end {
            return Err("start_slot greater than end_slot");
        }
        if u32::from(end) >= HASH_SLOT_COUNT {
            return Err("end_slot out of range");
        }
        Ok(Self { start, end })
    }

    pub(crate) fn start(self) -> u16 {
        self.start
    }

    pub(crate) fn end(self) -> u16 {
        self.end
    }

    pub(crate) fn contains(self, slot: u16) -> bool {
        slot >= self.start && slot <= self.end
    }
}

/// One sampled key whose computed slot falls outside its slot group's
/// inclusive `[start_slot, end_slot]` range. Construct via [`Self::new`],
/// which only succeeds when `computed_slot` is actually outside `range`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SlotMismatch {
    group_idx: usize,
    range: SlotRange,
    file_id: u64,
    sample_key: Vec<u8>,
    computed_slot: u16,
}

impl SlotMismatch {
    /// Returns `Some(self)` only when `computed_slot` lies outside `range`.
    /// In-range slots produce `None` so a caller cannot accidentally
    /// record a "mismatch" that wasn't one.
    pub(crate) fn new(
        group_idx: usize,
        range: SlotRange,
        file_id: u64,
        sample_key: Vec<u8>,
        computed_slot: u16,
    ) -> Option<Self> {
        if range.contains(computed_slot) {
            return None;
        }
        Some(Self {
            group_idx,
            range,
            file_id,
            sample_key,
            computed_slot,
        })
    }

    // Test-only accessors. Production code uses field access directly;
    // gating with `#[cfg(test)]` keeps the accessor surface out of
    // release builds entirely (which is why no `#[allow(dead_code)]`
    // is needed — non-test builds don't compile these at all). Add a
    // new accessor only when a real caller emerges.
    #[cfg(test)]
    pub(crate) fn group_idx(&self) -> usize {
        self.group_idx
    }

    #[cfg(test)]
    pub(crate) fn start_slot(&self) -> u16 {
        self.range.start()
    }

    #[cfg(test)]
    pub(crate) fn end_slot(&self) -> u16 {
        self.range.end()
    }

    #[cfg(test)]
    pub(crate) fn file_id(&self) -> u64 {
        self.file_id
    }

    #[cfg(test)]
    pub(crate) fn computed_slot(&self) -> u16 {
        self.computed_slot
    }
}

/// Aggregated validation outcome. Carries either a non-empty list of
/// per-key mismatches or a structured shape-error message; both forms are
/// rejection-worthy. `from_mismatches` returns `None` when the mismatch
/// list is empty so callers can use `Result<(), SlotValidationReport>` and
/// trust that any `Err` actually carries content.
#[derive(Debug, Clone)]
pub struct SlotValidationReport {
    keyspace: String,
    version: String,
    kind: ReportKind,
}

#[derive(Debug, Clone)]
enum ReportKind {
    /// `mismatches` is always non-empty by construction in
    /// `from_mismatches`. `shape_skipped_groups` is non-zero only in the
    /// mixed-state case (some groups produced mismatches, others hit
    /// shape errors) — it tells a consumer the mismatch list is
    /// incomplete, so callers branching on `is_shape_error()` alone don't
    /// miss the partial-skip state.
    Mismatches {
        mismatches: Vec<SlotMismatch>,
        shape_skipped_groups: usize,
    },
    /// Manifest or per_group contract violation that prevented validation
    /// from running on one or more owned slot groups. The `String` carries
    /// a one-line operator-facing summary; structured fields are emitted
    /// via `tracing::error!` at the call site.
    Shape(String),
}

impl SlotValidationReport {
    pub(crate) fn from_mismatches(
        keyspace: &str,
        version: &str,
        mismatches: Vec<SlotMismatch>,
        shape_skipped_groups: usize,
    ) -> Option<Self> {
        if mismatches.is_empty() {
            None
        } else {
            Some(Self {
                keyspace: keyspace.to_string(),
                version: version.to_string(),
                kind: ReportKind::Mismatches {
                    mismatches,
                    shape_skipped_groups,
                },
            })
        }
    }

    pub(crate) fn shape_error(keyspace: &str, version: &str, message: String) -> Self {
        Self {
            keyspace: keyspace.to_string(),
            version: version.to_string(),
            kind: ReportKind::Shape(message),
        }
    }

    pub(crate) fn keyspace(&self) -> &str {
        &self.keyspace
    }

    pub(crate) fn version(&self) -> &str {
        &self.version
    }

    pub(crate) fn mismatches(&self) -> &[SlotMismatch] {
        match &self.kind {
            ReportKind::Mismatches { mismatches, .. } => mismatches.as_slice(),
            ReportKind::Shape(_) => &[],
        }
    }

    #[cfg(test)]
    pub(crate) fn shape_message(&self) -> Option<&str> {
        match &self.kind {
            ReportKind::Shape(m) => Some(m.as_str()),
            ReportKind::Mismatches { .. } => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn is_shape_error(&self) -> bool {
        matches!(self.kind, ReportKind::Shape(_))
    }

    /// Number of owned slot groups that this validation run could not
    /// inspect because of shape errors. Non-zero on a mismatch report
    /// means the mismatch list is incomplete — callers branching on
    /// `is_shape_error()` alone would otherwise miss the partial-skip
    /// state. Always 0 on shape-error reports (the message captures the
    /// full picture there).
    #[cfg(test)]
    pub(crate) fn shape_skipped_groups(&self) -> usize {
        match &self.kind {
            ReportKind::Mismatches {
                shape_skipped_groups,
                ..
            } => *shape_skipped_groups,
            ReportKind::Shape(_) => 0,
        }
    }
}

impl fmt::Display for SlotValidationReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            ReportKind::Shape(message) => write!(
                f,
                "slot-routing validation failed (shape error): keyspace={} version={} reason={}",
                self.keyspace, self.version, message
            ),
            ReportKind::Mismatches {
                mismatches,
                shape_skipped_groups,
            } => {
                let skipped = match shape_skipped_groups {
                    0 => String::new(),
                    groups => format!(" shape_skipped_groups={groups}"),
                };
                let first: Vec<String> = mismatches
                    .iter()
                    .take(5)
                    .map(|m| {
                        format!(
                            "group={} range={}..={} file_id={} key=0x{} slot={}",
                            m.group_idx,
                            m.range.start(),
                            m.range.end(),
                            m.file_id,
                            hex::encode(&m.sample_key),
                            m.computed_slot,
                        )
                    })
                    .collect();
                write!(
                    f,
                    "slot-routing validation failed: keyspace={} version={} \
                     total_mismatches={}{skipped} first_5=[{}]",
                    self.keyspace,
                    self.version,
                    mismatches.len(),
                    first.join(", ")
                )
            }
        }
    }
}

/// Validate that every sampled key routes into the slot range its slot group
/// advertises. Returns `Err` on either per-key mismatches or any shape
/// error that prevents validation from completing — both must reject the
/// manifest so the previous published snapshot keeps running.
///
/// The caller must hold the `engine_snapshot` until validation completes —
/// validation reads the per-file metadata without taking ownership.
pub(crate) fn validate_slot_routing(
    keyspace: &str,
    files: &VersionedFileSet,
    engine_snapshot: &KeyspaceEngineSnapshot,
) -> Result<(), SlotValidationReport> {
    let bounds_per_group = engine_snapshot.file_bounds_per_group();
    validate_with_file_bounds(
        keyspace,
        &files.version,
        files.num_slot_groups,
        &files.slot_groups,
        &bounds_per_group,
    )
}

/// File-bounds-driven entry point: expands each `FileBounds` into one or
/// two `SampledKey` records (one when `min == max`; two when distinct),
/// then delegates to [`validate_with_samples`]. The dedup-when-equal
/// behaviour is *here*, not in the sstdb — the sstdb's `file_bounds()`
/// accessor is intentionally semantics-free, as documented in
/// `docs/specs/sstdb.md#file-bounds-accessor`.
///
/// Empty `min_user_key` is surfaced as a sample whose `key` is `&[]`.
/// `validate_with_samples` hashes it as `compute_slot("keyspace:")` and
/// validates it against the advertised range like any other sample —
/// some keyspaces (e.g. prefix-probability tables) legitimately store a
/// row for the empty prefix.
pub(crate) fn validate_with_file_bounds<'a>(
    keyspace: &str,
    version: &str,
    num_slot_groups: u32,
    slot_groups: &[VersionedSlotGroup],
    bounds_per_group: &[Option<Vec<FileBounds<'a>>>],
) -> Result<(), SlotValidationReport> {
    let per_group: Vec<Option<Vec<SampledKey<'a>>>> = bounds_per_group
        .iter()
        .map(|opt| opt.as_ref().map(|files| expand_bounds_to_samples(files)))
        .collect();
    validate_with_samples(keyspace, version, num_slot_groups, slot_groups, &per_group)
}

fn expand_bounds_to_samples<'a>(files: &[FileBounds<'a>]) -> Vec<SampledKey<'a>> {
    let mut samples = Vec::with_capacity(2 * files.len());
    for fb in files {
        samples.push(SampledKey {
            file_id: fb.file_id,
            key: fb.min_user_key,
        });
        if fb.min_user_key != fb.max_user_key {
            samples.push(SampledKey {
                file_id: fb.file_id,
                key: fb.max_user_key,
            });
        }
    }
    samples
}

/// Core validation loop, decoupled from `KeyspaceEngineSnapshot` so unit
/// tests can drive the exact production iteration without constructing a
/// real engine snapshot.
///
/// `per_group` is sized `num_slot_groups` and indexed by canonical
/// slot-group ordinal. `slot_groups` is the shard-filtered subset (only
/// groups this replica owns), so we walk it and re-derive the canonical
/// index for each entry before looking up sampled keys — otherwise on
/// non-zero shards every owned group falls through the silent skip path
/// and validation never runs.
pub(crate) fn validate_with_samples<'a>(
    keyspace: &str,
    version: &str,
    num_slot_groups: u32,
    slot_groups: &[VersionedSlotGroup],
    per_group: &[Option<Vec<SampledKey<'a>>>],
) -> Result<(), SlotValidationReport> {
    // Up-front check: a malformed `num_slot_groups` would panic in
    // `slot_to_group` (assert! in keyspace.rs). Convert to a structured
    // shape-error rejection so a bad manifest doesn't crash the reconciler
    // task.
    if !is_valid_slot_group_count(num_slot_groups) {
        let msg = format!(
            "invalid num_slot_groups={num_slot_groups}: must be a power of two in [1, {HASH_SLOT_COUNT}]"
        );
        tracing::error!(
            keyspace,
            version,
            num_slot_groups,
            "validate_with_samples: {msg}",
        );
        return Err(SlotValidationReport::shape_error(keyspace, version, msg));
    }

    let mut mismatches: Vec<SlotMismatch> = Vec::new();
    let mut shape_skipped_groups: usize = 0;

    let prefix_len = keyspace.len() + 1;
    let mut buf = Vec::with_capacity(prefix_len + 64);
    buf.extend_from_slice(keyspace.as_bytes());
    buf.push(b':');

    for slot_group in slot_groups {
        let group_idx = slot_to_group(u32::from(slot_group.start_slot), num_slot_groups);

        // Validate the manifest's advertised range. An inverted or
        // out-of-bounds range is a manifest bug; judging samples against
        // it would either always-pass or always-fail without telling the
        // operator why.
        let range = match SlotRange::try_new(slot_group.start_slot, slot_group.end_slot) {
            Ok(r) => r,
            Err(why) => {
                shape_skipped_groups += 1;
                tracing::error!(
                    keyspace,
                    version,
                    group_idx,
                    start = slot_group.start_slot,
                    end = slot_group.end_slot,
                    "validate_with_samples: invalid slot range: {why}",
                );
                continue;
            }
        };

        // Three cases for `per_group[group_idx]`:
        //   - `Some(non-empty)` → the validatable path.
        //   - `Some(empty)`     → contract violation; the spec promises
        //                          every SST contributes ≥1 sample. An
        //                          owned group with a snapshot but zero
        //                          samples shouldn't occur.
        //   - `None` (legitimate empty group, no SSTs) → skip.
        //   - out-of-bounds index → caller built `per_group` with the
        //                            wrong length; cannot validate.
        let sampled = match per_group.get(group_idx) {
            Some(None) => continue,
            Some(Some(samples)) if samples.is_empty() => {
                shape_skipped_groups += 1;
                tracing::error!(
                    keyspace,
                    version,
                    group_idx,
                    "validate_with_samples: owned group reports a snapshot but \
                     no sampled keys; treating as shape error",
                );
                continue;
            }
            Some(Some(samples)) => samples,
            None => {
                shape_skipped_groups += 1;
                tracing::error!(
                    keyspace,
                    version,
                    num_slot_groups,
                    per_group_len = per_group.len(),
                    group_idx,
                    "validate_with_samples: per_group shorter than num_slot_groups; \
                     owned slot group cannot be validated",
                );
                continue;
            }
        };

        for s in sampled {
            // An empty `s.key` is valid: it hashes as
            // `compute_slot("keyspace:")` — a well-defined slot under the
            // producer's contract — and is checked like any other sample.
            // Some keyspaces (e.g. prefix-probability tables) legitimately
            // store a row for the empty prefix; rejecting on empty keys
            // would refuse correct manifests.
            buf.truncate(prefix_len);
            buf.extend_from_slice(s.key);
            let slot = compute_slot(buf.as_slice());
            // `s.key` borrows from the engine snapshot; cloning into the
            // mismatch decouples the report from the snapshot's lifetime
            // so the rejection can be logged and propagated after the
            // snapshot is dropped. Allocation is bounded by the actual
            // mismatch count, not by total samples.
            if let Some(mismatch) =
                SlotMismatch::new(group_idx, range, s.file_id, s.key.to_vec(), slot)
            {
                mismatches.push(mismatch);
            }
        }
    }

    // Even if all *validatable* groups passed, reject when any owned
    // group hit a shape error: the caller cannot tell whether the skip
    // masked a misroute, and silently accepting would defeat the
    // feature's purpose.
    if shape_skipped_groups > 0 && mismatches.is_empty() {
        let msg = format!(
            "could not validate {shape_skipped_groups} owned slot group(s) due to shape errors"
        );
        return Err(SlotValidationReport::shape_error(keyspace, version, msg));
    }

    match SlotValidationReport::from_mismatches(keyspace, version, mismatches, shape_skipped_groups)
    {
        Some(report) => {
            log_mismatches(&report);
            Err(report)
        }
        None => Ok(()),
    }
}

/// Maximum number of mismatches logged individually. A producer-side
/// misroute can affect every SST in the manifest, and an unbounded
/// per-mismatch warn loop would flood log infra; the report itself still
/// carries every mismatch via `mismatches()` for forensic inspection.
const MISMATCH_LOG_CAP: usize = 100;

/// Display wrapper that writes a byte slice as lowercase hex without
/// allocating. Used in `log_mismatches` so the structured field is
/// formatted lazily by the tracing subscriber instead of eagerly via
/// `hex::encode` (which builds a `String` per call).
struct HexBytes<'a>(&'a [u8]);

impl fmt::Display for HexBytes<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for b in self.0 {
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

/// The mismatches to log one by one, and how many are left over.
fn split_at_log_cap(mismatches: &[SlotMismatch]) -> (&[SlotMismatch], usize) {
    let logged = mismatches.len().min(MISMATCH_LOG_CAP);
    (&mismatches[..logged], mismatches.len() - logged)
}

/// Emit one `tracing::warn!` per mismatch up to `MISMATCH_LOG_CAP`, then
/// one summary warn for any remainder. The level guard short-circuits the
/// loop entirely when WARN is not enabled.
fn log_mismatches(report: &SlotValidationReport) {
    if !tracing::enabled!(tracing::Level::WARN) {
        return;
    }
    let (logged, suppressed) = split_at_log_cap(report.mismatches());
    for m in logged {
        tracing::warn!(
            keyspace = %report.keyspace(),
            version = %report.version(),
            slot_group = m.group_idx,
            start_slot = m.range.start(),
            end_slot = m.range.end(),
            file_id = m.file_id,
            computed_slot = m.computed_slot,
            sample_key = %HexBytes(&m.sample_key),
            "slot-routing mismatch",
        );
    }
    if suppressed > 0 {
        tracing::warn!(
            keyspace = %report.keyspace(),
            version = %report.version(),
            suppressed,
            "additional slot-routing mismatches not individually logged",
        );
    }
}

#[cfg(test)]
mod tests;
