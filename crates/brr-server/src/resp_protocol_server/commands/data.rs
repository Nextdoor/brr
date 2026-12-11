//! Data command execution: GET, MGET, EXISTS.

use brr_protocol::RespValue;
use brr_storage::access::KeyspaceAccess;
use bytes::Bytes;
use futures::future::join_all;

use super::{access_err_to_resp, check_routing};
use crate::resp_protocol_server::keyspace::{parse_same_slot_keys, RoutedKey};
use crate::resp_protocol_server::ServerState;
use crate::topology::Topology;

pub(super) async fn execute_get<S: KeyspaceAccess>(
    state: &ServerState,
    topology: &Topology,
    key: &[u8],
    stores: &S,
) -> RespValue {
    let routed = match RoutedKey::parse(key) {
        Ok(v) => v,
        Err(resp) => return resp,
    };

    if let Some(moved) = check_routing(state, topology, routed.slot().get()) {
        return moved;
    }

    match stores
        .get(routed.keyspace(), routed.slot().get(), routed.storage_key())
        .await
    {
        Ok(Some(value)) => RespValue::bulk(value),
        Ok(None) => RespValue::null(),
        Err(e) => access_err_to_resp(&e),
    }
}

pub(super) async fn execute_mget<S: KeyspaceAccess>(
    state: &ServerState,
    topology: &Topology,
    keys: &[&[u8]],
    stores: &S,
) -> RespValue {
    if keys.is_empty() {
        return RespValue::array(vec![]);
    }

    let parsed = match parse_same_slot_keys(keys) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let slot = parsed[0].slot().get();

    if let Some(moved) = check_routing(state, topology, slot) {
        return moved;
    }

    let mut results: Vec<Option<Bytes>> = vec![None; keys.len()];

    let mut groups: std::collections::HashMap<&str, Vec<(usize, &[u8])>> =
        std::collections::HashMap::new();
    for (i, routed) in parsed.iter().enumerate() {
        groups
            .entry(routed.keyspace())
            .or_default()
            .push((i, routed.storage_key()));
    }

    // Look up the keyspace groups concurrently, as pipelined GETs already are,
    // so an MGET over N keyspaces waits for its slowest read instead of the
    // sum of all N. This matters to clients that read one entity from several
    // keyspaces with one MGET under a shared hash tag. One group, the common
    // case, is awaited directly.
    let lookups = groups.iter().map(|(ns, entries)| async move {
        let batch_keys: Vec<&[u8]> = entries.iter().map(|(_, k)| *k).collect();
        let values = stores
            .multi_get(ns, slot, &batch_keys, state.max_pipeline_depth)
            .await;
        (entries, values)
    });
    let outcomes = if groups.len() == 1 {
        let mut lookups = lookups;
        vec![lookups.next().expect("one group").await]
    } else {
        join_all(lookups).await
    };

    for (entries, values) in outcomes {
        match values {
            Ok(values) => {
                for ((idx, _), value) in entries.iter().zip(values) {
                    results[*idx] = value;
                }
            }
            Err(e) => return access_err_to_resp(&e),
        }
    }

    let resp_results: Vec<RespValue> = results
        .into_iter()
        .map(|v| match v {
            Some(data) => RespValue::bulk(data),
            None => RespValue::null(),
        })
        .collect();
    RespValue::array(resp_results)
}

pub(super) async fn execute_exists<S: KeyspaceAccess>(
    state: &ServerState,
    topology: &Topology,
    keys: &[&[u8]],
    stores: &S,
) -> RespValue {
    let parsed = match parse_same_slot_keys(keys) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let slot = match parsed.first() {
        Some(first) => first.slot().get(),
        None => return RespValue::Integer(0),
    };

    if let Some(route_error) = check_routing(state, topology, slot) {
        return route_error;
    }

    let mut groups: std::collections::HashMap<&str, Vec<&[u8]>> = std::collections::HashMap::new();
    for routed in &parsed {
        groups
            .entry(routed.keyspace())
            .or_default()
            .push(routed.storage_key());
    }

    let mut count = 0i64;
    for (ns, entries) in &groups {
        match stores
            .exists(ns, slot, entries, state.max_pipeline_depth)
            .await
        {
            Ok(existing) => count += existing,
            Err(e) => return access_err_to_resp(&e),
        }
    }

    RespValue::Integer(count)
}
