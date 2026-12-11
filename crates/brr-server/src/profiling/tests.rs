use super::*;

#[test]
fn parse_seconds_default() {
    assert_eq!(parse_seconds(None).unwrap(), 30);
    assert_eq!(parse_seconds(Some("")).unwrap(), 30);
    assert_eq!(parse_seconds(Some("other=1")).unwrap(), 30);
}

#[test]
fn parse_seconds_valid() {
    assert_eq!(parse_seconds(Some("seconds=1")).unwrap(), 1);
    assert_eq!(parse_seconds(Some("seconds=120")).unwrap(), 120);
    assert_eq!(parse_seconds(Some("seconds=10&foo=bar")).unwrap(), 10);
}

#[test]
fn parse_seconds_out_of_range() {
    assert!(parse_seconds(Some("seconds=0")).is_err());
    assert!(parse_seconds(Some("seconds=121")).is_err());
}

#[test]
fn parse_seconds_invalid() {
    assert!(parse_seconds(Some("seconds=abc")).is_err());
    assert!(parse_seconds(Some("seconds=-1")).is_err());
}

#[tokio::test]
async fn handle_cpu_profile_bad_query() {
    let resp = handle_cpu_profile(Some("seconds=abc")).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn handle_cpu_profile_concurrent_rejection() {
    // Hold the lock so the handler sees contention.
    let guard = CPU_PROFILE_LOCK.lock().await;
    let resp = handle_cpu_profile(Some("seconds=1")).await;
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    drop(guard);
}

#[tokio::test]
async fn plain_response_status_and_body() {
    use http_body_util::BodyExt;

    let resp = plain_response(StatusCode::IM_A_TEAPOT, "short and stout".into());
    assert_eq!(resp.status(), StatusCode::IM_A_TEAPOT);
    assert_eq!(resp.headers().get("Content-Type").unwrap(), "text/plain");

    let collected = resp.into_body().collect().await.unwrap();
    assert_eq!(collected.to_bytes().as_ref(), b"short and stout");
}

// -- decode_profile / inspect_heap_profile ------------------------------

fn gzip_profile(profile: &pprof::protos::Profile) -> Vec<u8> {
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Write as _;

    let mut buf = Vec::with_capacity(profile.encoded_len());
    profile.encode(&mut buf).unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(&buf).unwrap();
    encoder.finish().unwrap()
}

#[test]
fn decode_profile_round_trips_through_gzip() {
    use pprof::protos::{Location, Profile};

    let profile = Profile {
        string_table: vec!["".into()],
        location: vec![Location {
            id: 1,
            address: 0x1234,
            ..Default::default()
        }],
        ..Default::default()
    };
    let gzipped = gzip_profile(&profile);

    let decoded = decode_profile(&gzipped).expect("round-trip should succeed");
    assert_eq!(decoded.location.len(), 1);
    assert_eq!(decoded.location[0].address, 0x1234);
}

#[test]
fn decode_profile_rejects_garbage() {
    // Not gzip-framed; should fail at the decompressor.
    assert!(decode_profile(b"not gzip data").is_err());
}

#[test]
fn inspect_heap_profile_runs_on_symbolicated_profile() {
    use pprof::protos::{Line, Location, Profile};

    // Mimic what `jemalloc_pprof` with the `symbolize` feature produces:
    // every location has at least one Line entry.
    let profile = Profile {
        string_table: vec!["".into()],
        location: vec![Location {
            id: 1,
            address: 0xdead,
            line: vec![Line {
                function_id: 1,
                line: 42,
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    // Just exercise the code path; we can't capture tracing output here
    // without extra plumbing, and the side effect we care about is a log
    // line.
    inspect_heap_profile(&gzip_profile(&profile));
}

#[test]
fn inspect_heap_profile_handles_unparseable_input() {
    // Should not panic, just log a warning.
    inspect_heap_profile(b"definitely not a gzipped pprof profile");
}
