//! CPU and heap profiling endpoints.
//!
//! Gated behind the `profiling` cargo feature. Exposes two endpoints on the
//! HTTP status server:
//!
//! - `GET /debug/pprof/profile?seconds=N` — CPU profile (pprof protobuf)
//! - `GET /debug/pprof/heap` — heap allocation snapshot (gzipped pprof protobuf)
//!
//! Output is compatible with `go tool pprof`. Both endpoints return
//! self-contained protobuf with embedded symbol names, filenames, and line
//! numbers so that no separate binary or debug-info file is needed.

use std::time::Duration;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::{Response, StatusCode};
use pprof::protos::Message;
use tokio::sync::Mutex;
use tracing::{info, warn};

/// Global lock preventing concurrent CPU profiles.
static CPU_PROFILE_LOCK: Mutex<()> = Mutex::const_new(());

/// Handle `GET /debug/pprof/profile?seconds=N`.
///
/// Collects a CPU profile at 100 Hz for `seconds` (default 30, max 120),
/// then returns the pprof protobuf.
pub async fn handle_cpu_profile(query: Option<&str>) -> Response<Full<Bytes>> {
    let seconds = parse_seconds(query);
    let seconds = match seconds {
        Ok(s) => s,
        Err(msg) => return plain_response(StatusCode::BAD_REQUEST, msg),
    };

    // Only one CPU profile at a time.
    let guard = CPU_PROFILE_LOCK.try_lock();
    let _guard = match guard {
        Ok(g) => g,
        Err(_) => {
            return plain_response(
                StatusCode::TOO_MANY_REQUESTS,
                "A CPU profile is already in progress".into(),
            );
        }
    };

    // Run the profiler on a blocking thread since it sleeps for `seconds`.
    let result = tokio::task::spawn_blocking(move || collect_cpu_profile(seconds)).await;

    match result {
        Ok(Ok(data)) => Response::builder()
            .status(StatusCode::OK)
            .header("Content-Type", "application/octet-stream")
            .header(
                "Content-Disposition",
                "attachment; filename=\"cpu-profile.pb\"",
            )
            .body(Full::new(Bytes::from(data)))
            .unwrap(),
        Ok(Err(e)) => {
            warn!("CPU profile failed: {e}");
            plain_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("CPU profile failed: {e}"),
            )
        }
        Err(e) => {
            warn!("CPU profile task panicked: {e}");
            plain_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "CPU profile task panicked".into(),
            )
        }
    }
}

/// Handle `GET /debug/pprof/heap`.
///
/// Returns a gzipped pprof protobuf of current heap allocations.
pub async fn handle_heap_profile() -> Response<Full<Bytes>> {
    let prof_ctl = match jemalloc_pprof::PROF_CTL.as_ref() {
        Some(ctl) => ctl,
        None => {
            return plain_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "jemalloc profiling not available (prof:true not set)".into(),
            );
        }
    };

    let mut ctl = prof_ctl.lock().await;
    if !ctl.activated() {
        return plain_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "jemalloc profiling not activated".into(),
        );
    }

    match ctl.dump_pprof() {
        Ok(data) => {
            // `jemalloc_pprof` with the `symbolize` feature returns a gzipped
            // pprof protobuf with embedded function/line info — already
            // self-contained for `go tool pprof`. Inspect the output for
            // observability (warn loudly if symbolication produced nothing),
            // then forward the original bytes.
            inspect_heap_profile(&data);
            Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "application/octet-stream")
                .header(
                    "Content-Disposition",
                    "attachment; filename=\"heap-profile.pb.gz\"",
                )
                .body(Full::new(Bytes::from(data)))
                .unwrap()
        }
        Err(e) => {
            warn!("Heap profile dump failed: {e}");
            plain_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Heap profile dump failed: {e}"),
            )
        }
    }
}

// ---------------------------------------------------------------------------
// Internals
// ---------------------------------------------------------------------------

/// Parse `seconds` from a query string like `seconds=10`.
fn parse_seconds(query: Option<&str>) -> Result<u64, String> {
    let Some(query) = query else {
        return Ok(30);
    };

    for pair in query.split('&') {
        if let Some(val) = pair.strip_prefix("seconds=") {
            let s: u64 = val
                .parse()
                .map_err(|_| format!("invalid seconds value: {val}"))?;
            if !(1..=120).contains(&s) {
                return Err(format!("seconds must be between 1 and 120, got {s}"));
            }
            return Ok(s);
        }
    }

    Ok(30)
}

/// Collect a CPU profile (blocking — call from `spawn_blocking`).
fn collect_cpu_profile(seconds: u64) -> anyhow::Result<Vec<u8>> {
    let guard = pprof::ProfilerGuardBuilder::default()
        .frequency(100)
        .blocklist(&["libc", "libgcc", "pthread", "vdso"])
        .build()?;

    std::thread::sleep(Duration::from_secs(seconds));

    let report = guard.report().build()?;
    let profile = report.pprof()?;

    let mut buf = Vec::with_capacity(profile.encoded_len());
    profile.encode(&mut buf)?;
    Ok(buf)
}

/// Decode a gzipped pprof protobuf just enough to count how many locations
/// arrived with embedded line info from `pprof_util`'s `symbolize` pass.
/// On a healthy build, every location should be symbolicated. If symbol
/// resolution falls over (stripped binary, missing debug info, etc.), emit a
/// loud warning so operators notice — the alternative is silently shipping
/// useless profiles.
fn inspect_heap_profile(gzipped: &[u8]) {
    let input_bytes = gzipped.len();
    match decode_profile(gzipped) {
        Ok(profile) => {
            let total_locations = profile.location.len();
            let symbolicated_locations = profile
                .location
                .iter()
                .filter(|loc| !loc.line.is_empty())
                .count();
            let unsymbolicated_locations = total_locations - symbolicated_locations;

            if total_locations > 0 && symbolicated_locations == 0 {
                warn!(
                    input_bytes,
                    total_locations,
                    symbolicated_locations,
                    unsymbolicated_locations,
                    "Heap profile produced no symbolicated locations \
                     (check debug info in release binary and \
                     `jemalloc_pprof/symbolize` feature)"
                );
            } else {
                info!(
                    input_bytes,
                    total_locations,
                    symbolicated_locations,
                    unsymbolicated_locations,
                    "Heap profile captured"
                );
            }
        }
        Err(e) => {
            warn!(input_bytes, "Heap profile inspection failed: {e}");
        }
    }
}

fn decode_profile(gzipped: &[u8]) -> anyhow::Result<pprof::protos::Profile> {
    use flate2::read::GzDecoder;
    use std::io::Read as _;

    let mut decoder = GzDecoder::new(gzipped);
    let mut raw = Vec::new();
    decoder.read_to_end(&mut raw)?;
    pprof::protos::Profile::decode(raw.as_slice()).map_err(|e| anyhow::anyhow!("{e}"))
}

fn plain_response(status: StatusCode, body: String) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("Content-Type", "text/plain")
        .body(Full::new(Bytes::from(body)))
        .unwrap()
}

#[cfg(test)]
mod tests;
