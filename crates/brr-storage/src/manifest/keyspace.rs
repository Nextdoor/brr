//! Per-keyspace manifest data structures.
//!
//! The manifest format uses separate files per keyspace (e.g., `manifests/users.json`).
//! This enables:
//! - Independent keyspace updates
//! - Slot-group-based file filtering
//! - Removal by deleting the manifest file (the legacy `remove` field is
//!   still parsed and treated the same as a missing manifest)

use serde::de::{self, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;

use super::shard_assignment::slot_group_assignments;

use super::types::{FileInfo, ManifestError, VersionedFileSet, VersionedSlotGroup};

/// Total number of Valkey hash slots.
pub const HASH_SLOT_COUNT: u32 = 16384;

/// Map a hash slot to a slot-group index.
///
/// Uses floor division with the last group absorbing remainder slots.
pub fn slot_to_group(slot: u32, num_slot_groups: u32) -> usize {
    assert!(slot < HASH_SLOT_COUNT, "slot must be < {HASH_SLOT_COUNT}");
    assert!(
        is_valid_slot_group_count(num_slot_groups),
        "invalid slot-group count: {num_slot_groups}"
    );
    let slots_per_group = HASH_SLOT_COUNT / num_slot_groups;
    (slot / slots_per_group).min(num_slot_groups - 1) as usize
}

/// Returns true when `n` is a valid slot-group count.
pub fn is_valid_slot_group_count(n: u32) -> bool {
    (1..=HASH_SLOT_COUNT).contains(&n) && n.is_power_of_two()
}

/// Returns the canonical slot-group ranges for `num_slot_groups`.
pub fn get_slot_group_ranges(num_slot_groups: u32) -> Vec<(u16, u16)> {
    assert!(
        is_valid_slot_group_count(num_slot_groups),
        "invalid slot-group count: {num_slot_groups}"
    );
    let slots_per_group = HASH_SLOT_COUNT / num_slot_groups;
    (0..num_slot_groups)
        .map(|i| {
            let start = (i * slots_per_group) as u16;
            let end = if i == num_slot_groups - 1 {
                (HASH_SLOT_COUNT - 1) as u16
            } else {
                ((i + 1) * slots_per_group - 1) as u16
            };
            (start, end)
        })
        .collect()
}

/// Zero-padded display name for a slot-group range.
pub fn slot_group_name(start_slot: u16, end_slot: u16) -> String {
    format!("{start_slot:05}_{end_slot:05}")
}

/// Per-keyspace manifest.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(try_from = "RawKeyspaceManifest")]
pub struct KeyspaceManifest {
    /// Keyspace name (should match filename without `.json` extension).
    pub keyspace: String,
    /// Version string for the full manifest.
    pub version: String,
    /// Legacy removal marker. Keyspaces are removed by deleting their
    /// manifest file; a `remove: true` manifest is still accepted and
    /// treated the same as a missing manifest.
    pub remove: bool,
    /// Total number of slot groups used by this manifest.
    pub num_slot_groups: u32,
    /// Slot-group entries in canonical order.
    pub slot_groups: Vec<SlotGroupSpec>,
    /// How long after the manifest was written the publisher expects a newer
    /// one, in seconds. brr does not act on it; it only reports how far past
    /// it the manifest is, so a dataset that stopped publishing can alert.
    pub stale_after_secs: Option<u64>,
}

impl Serialize for KeyspaceManifest {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;

        if self.remove {
            let mut s = serializer.serialize_struct("KeyspaceManifest", 2)?;
            s.serialize_field("keyspace", &self.keyspace)?;
            s.serialize_field("remove", &true)?;
            s.end()
        } else {
            let len = if self.stale_after_secs.is_some() {
                5
            } else {
                4
            };
            let mut s = serializer.serialize_struct("KeyspaceManifest", len)?;
            s.serialize_field("keyspace", &self.keyspace)?;
            s.serialize_field("version", &self.version)?;
            s.serialize_field("num_slot_groups", &self.num_slot_groups)?;
            s.serialize_field("slot_groups", &self.slot_groups)?;
            if let Some(stale_after_secs) = self.stale_after_secs {
                s.serialize_field("stale_after_secs", &stale_after_secs)?;
            }
            s.end()
        }
    }
}

struct RawKeyspaceManifest {
    keyspace: String,
    version: String,
    remove: bool,
    num_slot_groups: Option<u32>,
    slot_groups: Vec<RawSlotGroupSpec>,
    /// Kept as raw JSON and parsed on its own, so a malformed value (even one
    /// serde_json rejects outright, like `1e400`) cannot fail the manifest.
    stale_after_secs: Option<Box<RawValue>>,
    /// The key appeared more than once, which makes the threshold ambiguous.
    stale_after_secs_repeated: bool,
}

/// Hand-written so that `stale_after_secs`, which only feeds an alerting
/// gauge, can never fail a manifest, not even by repeating: brr releases
/// before the field ignored it entirely. Every other field keeps the derived
/// behavior: a repeated key is an error, and so is a value of the wrong type.
impl<'de> Deserialize<'de> for RawKeyspaceManifest {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        const FIELDS: &[&str] = &[
            "keyspace",
            "version",
            "remove",
            "num_slot_groups",
            "slot_groups",
            "stale_after_secs",
        ];
        deserializer.deserialize_struct("RawKeyspaceManifest", FIELDS, RawKeyspaceManifestVisitor)
    }
}

struct RawKeyspaceManifestVisitor;

impl<'de> Visitor<'de> for RawKeyspaceManifestVisitor {
    type Value = RawKeyspaceManifest;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a keyspace manifest object")
    }

    /// The positional form a derived deserializer also accepts, in field order.
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let keyspace = seq
            .next_element()?
            .ok_or_else(|| de::Error::invalid_length(0, &self))?;
        Ok(RawKeyspaceManifest {
            keyspace,
            version: seq.next_element()?.unwrap_or_default(),
            remove: seq.next_element()?.unwrap_or_default(),
            num_slot_groups: seq.next_element::<Option<u32>>()?.flatten(),
            slot_groups: seq.next_element()?.unwrap_or_default(),
            stale_after_secs: seq.next_element::<Option<Box<RawValue>>>()?.flatten(),
            stale_after_secs_repeated: false,
        })
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        fn set<T, E: de::Error>(
            slot: &mut Option<T>,
            field: &'static str,
            value: T,
        ) -> Result<(), E> {
            if slot.replace(value).is_some() {
                return Err(E::duplicate_field(field));
            }
            Ok(())
        }

        let mut keyspace = None;
        let mut version = None;
        let mut remove = None;
        let mut num_slot_groups = None;
        let mut slot_groups = None;
        let mut stale_after_secs: Option<Option<Box<RawValue>>> = None;
        let mut stale_after_secs_repeated = false;
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "keyspace" => set(&mut keyspace, "keyspace", map.next_value()?)?,
                "version" => set(&mut version, "version", map.next_value()?)?,
                "remove" => set(&mut remove, "remove", map.next_value()?)?,
                "num_slot_groups" => {
                    set(&mut num_slot_groups, "num_slot_groups", map.next_value()?)?;
                }
                "slot_groups" => set(&mut slot_groups, "slot_groups", map.next_value()?)?,
                "stale_after_secs" => {
                    let value = map.next_value::<Option<Box<RawValue>>>()?;
                    stale_after_secs_repeated |= stale_after_secs.replace(value).is_some();
                }
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(RawKeyspaceManifest {
            keyspace: keyspace.ok_or_else(|| de::Error::missing_field("keyspace"))?,
            version: version.unwrap_or_default(),
            remove: remove.unwrap_or_default(),
            num_slot_groups: num_slot_groups.flatten(),
            slot_groups: slot_groups.unwrap_or_default(),
            stale_after_secs: stale_after_secs.flatten(),
            stale_after_secs_repeated,
        })
    }
}

/// `stale_after_secs` only feeds an alerting gauge, so a value that is not a
/// non-negative integer is dropped with a warning instead of making the
/// manifest invalid, which would hold back an otherwise loadable keyspace.
fn parse_stale_after_secs(keyspace: &str, value: &RawValue) -> Option<u64> {
    let secs = serde_json::from_str::<u64>(value.get()).ok();
    if secs.is_none() {
        // The length, not the value: a malformed value can be arbitrarily
        // large, and a filesystem source re-parses it on every poll.
        tracing::warn!(
            keyspace,
            value_bytes = value.get().len(),
            "Ignoring stale_after_secs: not a non-negative integer"
        );
    }
    secs
}

/// Raw slot-group form that still parses the legacy `delta` field.
///
/// Delta updates are no longer supported. The field is parsed only so a
/// manifest that still carries delta files fails validation loudly instead
/// of being served without the delta content its producer intended.
#[derive(Deserialize)]
struct RawSlotGroupSpec {
    start_slot: u16,
    end_slot: u16,
    base: Vec<FileInfo>,
    #[serde(default)]
    delta: Vec<FileInfo>,
}

impl TryFrom<RawKeyspaceManifest> for KeyspaceManifest {
    type Error = ManifestError;

    fn try_from(raw: RawKeyspaceManifest) -> Result<Self, Self::Error> {
        if raw.keyspace.is_empty() {
            return Err(ManifestError::MissingField(
                "keyspace name is empty".to_string(),
            ));
        }

        if raw.remove {
            return Ok(Self {
                keyspace: raw.keyspace,
                version: String::new(),
                remove: true,
                num_slot_groups: 0,
                slot_groups: Vec::new(),
                stale_after_secs: None,
            });
        }

        if raw.version.is_empty() {
            return Err(ManifestError::MissingField(format!(
                "keyspace '{}' has no version (and remove is false)",
                raw.keyspace
            )));
        }

        let num_slot_groups = raw.num_slot_groups.ok_or_else(|| {
            ManifestError::MissingField(format!(
                "keyspace '{}' has no num_slot_groups (and remove is false)",
                raw.keyspace
            ))
        })?;

        if !is_valid_slot_group_count(num_slot_groups) {
            return Err(ManifestError::ValidationError(format!(
                "keyspace '{}': num_slot_groups {} must be a power of two in [1, {}]",
                raw.keyspace, num_slot_groups, HASH_SLOT_COUNT
            )));
        }

        if raw.slot_groups.len() != num_slot_groups as usize {
            return Err(ManifestError::ValidationError(format!(
                "keyspace '{}': slot_groups len {} does not match num_slot_groups {}",
                raw.keyspace,
                raw.slot_groups.len(),
                num_slot_groups
            )));
        }

        let canonical_ranges = get_slot_group_ranges(num_slot_groups);
        for (idx, (group, (expected_start, expected_end))) in raw
            .slot_groups
            .iter()
            .zip(canonical_ranges.iter().copied())
            .enumerate()
        {
            if group.start_slot > group.end_slot {
                return Err(ManifestError::ValidationError(format!(
                    "slot group {} in keyspace '{}' has invalid slot range: start ({}) > end ({})",
                    idx, raw.keyspace, group.start_slot, group.end_slot
                )));
            }

            if group.start_slot != expected_start || group.end_slot != expected_end {
                return Err(ManifestError::ValidationError(format!(
                    "slot group {} in keyspace '{}' must use canonical range [{}, {}], got [{}, {}]",
                    idx,
                    raw.keyspace,
                    expected_start,
                    expected_end,
                    group.start_slot,
                    group.end_slot
                )));
            }

            if !group.delta.is_empty() {
                return Err(ManifestError::ValidationError(format!(
                    "slot group {} in keyspace '{}' contains {} delta file(s); delta updates \
                     are no longer supported — publish a complete snapshot instead",
                    idx,
                    raw.keyspace,
                    group.delta.len()
                )));
            }
        }

        let stale_after_secs = if raw.stale_after_secs_repeated {
            tracing::warn!(
                keyspace = %raw.keyspace,
                "Ignoring stale_after_secs: the key appears more than once"
            );
            None
        } else {
            raw.stale_after_secs
                .as_deref()
                .and_then(|value| parse_stale_after_secs(&raw.keyspace, value))
        };

        Ok(Self {
            keyspace: raw.keyspace,
            version: raw.version,
            remove: false,
            num_slot_groups,
            slot_groups: raw
                .slot_groups
                .into_iter()
                .map(|group| SlotGroupSpec {
                    start_slot: group.start_slot,
                    end_slot: group.end_slot,
                    base: group.base,
                })
                .collect(),
            stale_after_secs,
        })
    }
}

/// Storage specification for a single slot group.
///
/// Deliberately not `Deserialize`: parsing must route through
/// [`KeyspaceManifest`], whose raw form is what rejects manifests that still
/// carry legacy delta files. A direct `Deserialize` here would silently drop
/// a `delta` key instead.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct SlotGroupSpec {
    /// Inclusive start slot for this slot group.
    pub start_slot: u16,
    /// Inclusive end slot for this slot group.
    pub end_slot: u16,
    /// Snapshot SST files for this slot group.
    pub base: Vec<FileInfo>,
}

impl KeyspaceManifest {
    /// Parse a keyspace manifest from JSON.
    pub fn from_json(json: &str) -> Result<Self, ManifestError> {
        Ok(serde_json::from_str(json)?)
    }

    /// Serialize a keyspace manifest to JSON.
    pub fn to_json(&self) -> Result<String, ManifestError> {
        Ok(serde_json::to_string_pretty(self)?)
    }

    /// Returns true when this is a legacy removal manifest (treated the
    /// same as a missing manifest: the keyspace has no data manifest).
    pub fn is_removal(&self) -> bool {
        self.remove
    }

    /// Returns every referenced file across all slot groups in canonical order.
    pub fn all_files(&self) -> Vec<&FileInfo> {
        self.slot_groups
            .iter()
            .flat_map(|slot_group| slot_group.base.iter())
            .collect()
    }

    /// Returns this manifest as a versioned file set.
    pub fn versioned_files(&self) -> VersionedFileSet {
        VersionedFileSet::with_slot_groups(
            self.version.clone(),
            self.num_slot_groups,
            self.slot_groups
                .iter()
                .map(|slot_group| {
                    VersionedSlotGroup::new(
                        slot_group.start_slot,
                        slot_group.end_slot,
                        slot_group.base.clone(),
                    )
                })
                .collect(),
        )
    }

    /// Returns the canonical slot-group ordinals owned by `shard_id`.
    ///
    /// Slot groups are assigned to shards by Maglev hashing
    /// ([`slot_group_assignments`]), so ownership is generally non-contiguous:
    /// the returned ordinals are the `g` in `0..num_slot_groups` for which the
    /// assignment yields `shard_id`. This is the storage-side mirror of the
    /// routing layer's slot-range computation; both call the same assignment so
    /// a shard fetches exactly the files for the slot groups it serves.
    ///
    /// The ordinals are returned in ascending (canonical) order.
    pub fn owned_slot_group_indices_for(
        shard_id: u32,
        shard_count: usize,
        num_slot_groups: u32,
    ) -> Vec<usize> {
        assert!(shard_count > 0, "shard_count must be > 0");
        assert!(
            (shard_id as usize) < shard_count,
            "shard_id ({shard_id}) must be < shard_count ({shard_count})",
        );
        assert!(
            shard_count <= num_slot_groups as usize,
            "shard_count ({shard_count}) must be <= num_slot_groups ({num_slot_groups})",
        );

        let assignments = slot_group_assignments(shard_count as u32, num_slot_groups);
        (0..num_slot_groups as usize)
            .filter(|&group| assignments[group] == shard_id)
            .collect()
    }

    /// Returns the slot groups owned by `shard_id`, in canonical order.
    pub fn owned_slot_groups(&self, shard_id: u32, shard_count: usize) -> Vec<&SlotGroupSpec> {
        Self::owned_slot_group_indices_for(shard_id, shard_count, self.num_slot_groups)
            .into_iter()
            .map(|group| &self.slot_groups[group])
            .collect()
    }
}

impl SlotGroupSpec {
    /// Returns true when `slot` falls within this group's range.
    pub fn contains_slot(&self, slot: u16) -> bool {
        slot >= self.start_slot && slot <= self.end_slot
    }

    /// Returns the slot range as `(start, end)`.
    pub fn slot_range(&self) -> (u16, u16) {
        (self.start_slot, self.end_slot)
    }

    /// Returns the number of slots covered by this group.
    pub fn slot_count(&self) -> u32 {
        u32::from(self.end_slot) - u32::from(self.start_slot) + 1
    }
}

#[cfg(test)]
mod tests;
