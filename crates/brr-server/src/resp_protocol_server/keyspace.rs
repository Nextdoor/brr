use brr_protocol::{compute_slot, RespValue};

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) struct Slot(u16);

impl Slot {
    #[inline]
    pub(super) fn get(self) -> u16 {
        self.0
    }
}

#[derive(Debug)]
pub(super) struct RoutedKey<'a> {
    keyspace: &'a str,
    storage_key: &'a [u8],
    slot: Slot,
}

impl<'a> RoutedKey<'a> {
    pub(super) fn parse(raw: &'a [u8]) -> Result<Self, RespValue> {
        let (keyspace, storage_key) = parse_key(raw)?;
        Ok(Self {
            keyspace,
            storage_key,
            slot: Slot(compute_slot(raw)),
        })
    }

    #[inline]
    pub(super) fn keyspace(&self) -> &'a str {
        self.keyspace
    }

    #[inline]
    pub(super) fn storage_key(&self) -> &'a [u8] {
        self.storage_key
    }

    #[inline]
    pub(super) fn slot(&self) -> Slot {
        self.slot
    }
}

pub(super) fn parse_same_slot_keys<'a>(keys: &[&'a [u8]]) -> Result<Vec<RoutedKey<'a>>, RespValue> {
    let mut routed = Vec::with_capacity(keys.len());
    let mut expected_slot = None;
    for key in keys {
        let parsed = RoutedKey::parse(key)?;
        if let Some(slot) = expected_slot {
            if slot != parsed.slot() {
                return Err(RespValue::error(
                    "CROSSSLOT Keys in request don't hash to the same slot".to_string(),
                ));
            }
        } else {
            expected_slot = Some(parsed.slot());
        }
        routed.push(parsed);
    }
    Ok(routed)
}

/// Parse a full key into `(keyspace, storage_key)` with a single scan.
///
/// Keys follow the format `keyspace:storage_key` (e.g. `"bench:123"`).
/// Returns borrowed slices — zero-copy, zero-allocation on the happy path.
#[inline]
pub(super) fn parse_key(key: &[u8]) -> Result<(&str, &[u8]), RespValue> {
    let colon_pos = key.iter().position(|&b| b == b':').ok_or_else(|| {
        RespValue::error("ERR invalid key format: missing keyspace prefix".to_string())
    })?;
    if colon_pos == 0 {
        return Err(RespValue::error(
            "ERR invalid key format: empty keyspace".to_string(),
        ));
    }
    let keyspace = std::str::from_utf8(&key[..colon_pos]).map_err(|_| {
        RespValue::error("ERR invalid key format: missing keyspace prefix".to_string())
    })?;
    Ok((keyspace, &key[colon_pos + 1..]))
}

#[cfg(test)]
mod tests;
