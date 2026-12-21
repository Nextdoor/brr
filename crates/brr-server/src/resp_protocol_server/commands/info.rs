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
/// Follows the Valkey INFO convention: `# Section\r\nkey:value\r\n` lines, with
/// a blank line between sections and none after the last, as Valkey's
/// `genValkeyInfoString` writes them. Unrecognized section names return an
/// empty string (Valkey behavior).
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
        begin_section(&mut out, "Server");
        let _ = write!(out, "brr_version:{}\r\n", env!("CARGO_PKG_VERSION"));
        let _ = write!(out, "brr_name:BRR\r\n");
        let _ = write!(out, "brr_mode:cluster\r\n");
        let _ = write!(out, "process_id:{}\r\n", std::process::id());
        let _ = write!(
            out,
            "uptime_in_seconds:{}\r\n",
            state.started_at.elapsed().as_secs()
        );
        if let Some(zone) = &state.availability_zone {
            let _ = write!(out, "availability_zone:{zone}\r\n");
        }
    }

    // # Keyspace (aggregate summary only)
    if all || sec == Some("keyspace") {
        // O(1) read of the coordinator's pre-computed summary — INFO never
        // iterates the keyspace set on the request path.
        let totals = state.coordinator.summary_snapshot().totals;

        begin_section(&mut out, "Keyspace");
        let _ = write!(out, "keyspace_count:{}\r\n", totals.keyspace_count);
        let _ = write!(out, "total_sst_files:{}\r\n", totals.total_files);
        let _ = write!(
            out,
            "total_dataset_size_bytes:{}\r\n",
            totals.total_size_bytes
        );
        let _ = write!(
            out,
            "total_dataset_size_human:{}\r\n",
            format_human_bytes(totals.total_size_bytes)
        );
    }

    // # Reconciliation
    if all || sec == Some("reconciliation") {
        let counts = state.coordinator.summary_snapshot().state_counts;
        let overall = brr_storage::OverallStatus::from_counts(&counts);

        begin_section(&mut out, "Reconciliation");
        let _ = write!(out, "status:{overall}\r\n");
        let _ = write!(out, "keyspaces_ready:{}\r\n", counts.ready);
        let _ = write!(out, "keyspaces_updating:{}\r\n", counts.updating);
        let _ = write!(out, "keyspaces_degraded:{}\r\n", counts.degraded);
        let _ = write!(out, "keyspaces_error:{}\r\n", counts.error);
        let _ = write!(out, "keyspaces_initializing:{}\r\n", counts.initializing);
    }

    out
}

/// Start an INFO section: a blank line to end the previous section, if any,
/// then the `# Name` header.
fn begin_section(out: &mut String, name: &str) {
    if !out.is_empty() {
        out.push_str("\r\n");
    }
    out.push_str("# ");
    out.push_str(name);
    out.push_str("\r\n");
}

#[cfg(test)]
mod tests;
