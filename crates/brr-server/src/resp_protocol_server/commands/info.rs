//! INFO command implementation.

use crate::resp_protocol_server::ServerState;

/// Format a byte count as a human-readable string (e.g., "1.50G", "256.00M").
///
/// Uses binary units (1K = 1024) matching Valkey convention.
pub(crate) fn format_human_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = KIB * 1024.0;
    const GIB: f64 = MIB * 1024.0;
    const TIB: f64 = GIB * 1024.0;

    let b = bytes as f64;
    if b >= TIB {
        format!("{:.2}T", b / TIB)
    } else if b >= GIB {
        format!("{:.2}G", b / GIB)
    } else if b >= MIB {
        format!("{:.2}M", b / MIB)
    } else if b >= KIB {
        format!("{:.2}K", b / KIB)
    } else {
        format!("{bytes}B")
    }
}

/// Build the INFO response string, optionally filtered to a single section.
///
/// Follows the Valkey INFO convention: `# Section\nkey:value\n` pairs separated
/// by blank lines. Unrecognized section names return an empty string (Valkey behavior).
///
/// Supported sections: `server`, `keyspace`, and `reconciliation`.
pub(crate) fn build_info_response(state: &ServerState, section: Option<&str>) -> String {
    use std::fmt::Write;

    let mut out = String::with_capacity(1024);
    let all = section.is_none();

    // Normalize the section filter to lowercase for case-insensitive matching.
    let sec = section.map(str::to_ascii_lowercase);
    let sec = sec.as_deref();

    // # Server
    if all || sec == Some("server") {
        let _ = writeln!(out, "# Server");
        let _ = writeln!(out, "brr_version:{}", env!("CARGO_PKG_VERSION"));
        let _ = writeln!(out, "brr_name:BRR");
        let _ = writeln!(out, "brr_mode:cluster");
        let _ = writeln!(out, "process_id:{}", std::process::id());
        let _ = writeln!(
            out,
            "uptime_in_seconds:{}",
            state.started_at.elapsed().as_secs()
        );
        if let Some(zone) = &state.availability_zone {
            let _ = writeln!(out, "availability_zone:{zone}");
        }
        let _ = writeln!(out);
    }

    // # Keyspace (aggregate summary only)
    if all || sec == Some("keyspace") {
        // O(1) read of the coordinator's pre-computed summary — INFO never
        // iterates the keyspace set on the request path.
        let totals = state.coordinator.summary_snapshot().totals;

        let _ = writeln!(out, "# Keyspace");
        let _ = writeln!(out, "keyspace_count:{}", totals.keyspace_count);
        let _ = writeln!(out, "total_sst_files:{}", totals.total_files);
        let _ = writeln!(out, "total_dataset_size_bytes:{}", totals.total_size_bytes);
        let _ = writeln!(
            out,
            "total_dataset_size_human:{}",
            format_human_bytes(totals.total_size_bytes)
        );
        let _ = writeln!(out);
    }

    // # Reconciliation
    if all || sec == Some("reconciliation") {
        let counts = state.coordinator.summary_snapshot().state_counts;
        let overall = brr_storage::OverallStatus::from_counts(&counts);

        let _ = writeln!(out, "# Reconciliation");
        let _ = writeln!(out, "status:{overall}");
        let _ = writeln!(out, "keyspaces_ready:{}", counts.ready);
        let _ = writeln!(out, "keyspaces_updating:{}", counts.updating);
        let _ = writeln!(out, "keyspaces_degraded:{}", counts.degraded);
        let _ = writeln!(out, "keyspaces_error:{}", counts.error);
        let _ = writeln!(out, "keyspaces_initializing:{}", counts.initializing);
        let _ = writeln!(out);
    }

    out
}

#[cfg(test)]
mod tests;
