use super::*;
use brr_storage::test_support::no_poll_coordinator;
use brr_storage::{OverallStatus, StateCountSummary};
use tempfile::TempDir;

fn create_test_coordinator() -> (TempDir, Arc<Coordinator>) {
    let tmp = TempDir::new().unwrap();
    let coordinator = Arc::new(no_poll_coordinator(tmp.path()));
    (tmp, coordinator)
}

#[test]
fn test_overall_status_empty() {
    let counts = StateCountSummary::default();
    assert_eq!(OverallStatus::from_counts(&counts), OverallStatus::Empty);
}

#[test]
fn test_overall_status_ready() {
    let counts = StateCountSummary {
        ready: 3,
        ..Default::default()
    };
    assert_eq!(OverallStatus::from_counts(&counts), OverallStatus::Ready);
}

#[test]
fn test_overall_status_updating() {
    let counts = StateCountSummary {
        ready: 2,
        updating: 1,
        ..Default::default()
    };
    assert_eq!(OverallStatus::from_counts(&counts), OverallStatus::Updating);
}

#[test]
fn test_overall_status_degraded() {
    let counts = StateCountSummary {
        ready: 2,
        degraded: 1,
        ..Default::default()
    };
    assert_eq!(OverallStatus::from_counts(&counts), OverallStatus::Degraded);
}

#[test]
fn test_overall_status_error() {
    let counts = StateCountSummary {
        ready: 2,
        error: 1,
        ..Default::default()
    };
    assert_eq!(OverallStatus::from_counts(&counts), OverallStatus::Error);
}

#[test]
fn test_overall_status_initializing() {
    let counts = StateCountSummary {
        initializing: 2,
        ..Default::default()
    };
    assert_eq!(
        OverallStatus::from_counts(&counts),
        OverallStatus::Initializing
    );
}

#[test]
fn test_overall_status_initializing_with_ready() {
    // If some are ready and some are initializing, we're ready overall
    let counts = StateCountSummary {
        ready: 1,
        initializing: 1,
        ..Default::default()
    };
    assert_eq!(OverallStatus::from_counts(&counts), OverallStatus::Ready);
}

#[test]
fn test_handle_health() {
    let response = handle_health();
    assert_eq!(response.status(), StatusCode::OK);
}

#[test]
fn test_handle_startup_serving() {
    let response = handle_startup(ServerPhase::Serving);
    assert_eq!(response.status(), StatusCode::OK);
}

#[test]
fn test_handle_startup_starting() {
    // Starting is the window between HTTP-server-spawned and
    // data-plane-ready. /startup must NOT report 200 here, otherwise the
    // kubelet trusts an unready pod and routes early.
    let response = handle_startup(ServerPhase::Starting);
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[test]
fn test_handle_startup_propagating() {
    // Phase ≥ Propagating means shutdown has begun and k8s should stop
    // routing new traffic.
    let response = handle_startup(ServerPhase::Propagating);
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[test]
fn test_handle_startup_draining_and_beyond() {
    for phase in [
        ServerPhase::Draining,
        ServerPhase::ForceClose,
        ServerPhase::Done,
    ] {
        let response = handle_startup(phase);
        assert_eq!(
            response.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "phase {phase:?} must fail readiness"
        );
    }
}

#[test]
fn test_handle_status_json() {
    let (_tmp, coordinator) = create_test_coordinator();
    coordinator.create_ready_store("ns1".to_string());

    let response = handle_status(&coordinator);
    assert_eq!(response.status(), StatusCode::OK);

    // Check content type
    let content_type = response.headers().get("Content-Type").unwrap();
    assert_eq!(content_type, "application/json");
}

#[test]
fn test_not_found() {
    let response = not_found();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

// ---- Response body validation ----

async fn body_string(response: Response<Full<Bytes>>) -> String {
    use http_body_util::BodyExt;
    let collected = response.into_body().collect().await.unwrap();
    String::from_utf8(collected.to_bytes().to_vec()).unwrap()
}

#[tokio::test]
async fn test_status_json_content() {
    let (_tmp, coordinator) = create_test_coordinator();
    coordinator.create_ready_store("ns1".to_string());

    let response = handle_status(&coordinator);
    let body = body_string(response).await;
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();

    assert_eq!(json["status"], "ready");
    assert_eq!(json["keyspace_count"], 1);
    assert_eq!(json["counts"]["ready"], 1);
    assert_eq!(json["counts"]["degraded"], 0);
    assert_eq!(json["keyspaces"][0]["name"], "ns1");
    assert_eq!(json["keyspaces"][0]["status"], "ready");
    // phase should be absent when idle
    assert!(json["keyspaces"][0]["phase"].is_null());
    // consecutive_failures should be absent when 0
    assert!(json["keyspaces"][0]["consecutive_failures"].is_null());
    // Error fields should be absent for healthy keyspace
    assert!(json["keyspaces"][0]["last_error"].is_null());
    assert!(json["keyspaces"][0]["last_error_ts"].is_null());
    assert!(json["keyspaces"][0]["last_error_version"].is_null());
}

#[tokio::test]
async fn test_status_json_degraded_with_failures() {
    let (_tmp, coordinator) = create_test_coordinator();
    let store = coordinator.create_ready_store("ns1".to_string());

    // Simulate a failed update cycle: begin → fail with threshold 1 → degraded
    store.begin_update();
    store.fail_update(1, "test error", None);

    let response = handle_status(&coordinator);
    let body = body_string(response).await;
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();

    assert_eq!(json["status"], "degraded");
    assert_eq!(json["keyspaces"][0]["status"], "degraded");
    assert_eq!(
        json["keyspaces"][0]["consecutive_failures"], 1,
        "failure count should be visible in JSON when > 0"
    );
    // last_update_success should be an RFC 3339 string
    assert!(
        json["keyspaces"][0]["last_update_success"]
            .as_str()
            .is_some(),
        "last_update_success should be a string timestamp"
    );
    // Error context should be present
    assert_eq!(json["keyspaces"][0]["last_error"], "test error");
    assert!(
        json["keyspaces"][0]["last_error_ts"].as_str().is_some(),
        "last_error_ts should be a string timestamp"
    );
    // last_error_version should be absent when None
    assert!(json["keyspaces"][0]["last_error_version"].is_null());
}

#[tokio::test]
async fn test_status_json_updating_keyspace() {
    let (_tmp, coordinator) = create_test_coordinator();
    let store = coordinator.create_ready_store("ns1".to_string());
    store.begin_update();

    let response = handle_status(&coordinator);
    let body = body_string(response).await;
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();

    assert_eq!(json["status"], "updating");
    assert_eq!(json["keyspaces"][0]["status"], "updating");
    assert!(json["keyspaces"][0]["phase"].is_string());
}

#[tokio::test]
async fn test_status_json_empty() {
    let (_tmp, coordinator) = create_test_coordinator();
    let response = handle_status(&coordinator);
    let body = body_string(response).await;
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();

    assert_eq!(json["status"], "empty");
    assert_eq!(json["keyspace_count"], 0);
}

#[test]
fn test_overall_status_error_takes_precedence() {
    // Error takes precedence over degraded
    let counts = StateCountSummary {
        ready: 1,
        degraded: 1,
        error: 1,
        ..Default::default()
    };
    assert_eq!(OverallStatus::from_counts(&counts), OverallStatus::Error);
}

// ---- /metrics endpoint ----

#[test]
fn test_handle_metrics_disabled() {
    let response = handle_metrics(None);
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

fn serving_phase() -> Arc<PhaseCell> {
    Arc::new(PhaseCell::new(ServerPhase::Serving))
}

#[tokio::test]
async fn test_metrics_endpoint_disabled_via_routing() {
    let (_tmp, coordinator) = create_test_coordinator();

    let req = Request::builder()
        .method(Method::GET)
        .uri("/metrics")
        .body(())
        .unwrap();
    let resp = handle_request(req, Arc::clone(&coordinator), None, serving_phase())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    let body = body_string(resp).await;
    assert_eq!(body, "Metrics disabled");
}

#[tokio::test]
async fn test_startup_endpoint_pending_via_routing() {
    let (_tmp, coordinator) = create_test_coordinator();

    let req = Request::builder()
        .method(Method::GET)
        .uri("/startup")
        .body(())
        .unwrap();
    let resp = handle_request(
        req,
        Arc::clone(&coordinator),
        None,
        Arc::new(PhaseCell::new(ServerPhase::Starting)),
    )
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = body_string(resp).await;
    assert_eq!(body, "not ready (starting)");
}

// ---- Request routing ----

#[tokio::test]
async fn test_handle_request_routing() {
    let (_tmp, coordinator) = create_test_coordinator();
    let phase = serving_phase();

    let cases = vec![
        (Method::GET, "/health", StatusCode::OK),
        (Method::GET, "/startup", StatusCode::OK),
        (Method::GET, "/status", StatusCode::OK),
        (Method::GET, "/unknown", StatusCode::NOT_FOUND),
        (Method::POST, "/health", StatusCode::NOT_FOUND),
    ];

    for (method, path, expected_status) in cases {
        let req = Request::builder()
            .method(&method)
            .uri(path)
            .body(())
            .unwrap();
        let resp = handle_request(req, Arc::clone(&coordinator), None, Arc::clone(&phase))
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            expected_status,
            "{method} {path} expected {expected_status}"
        );
    }

    // Verify /status returns JSON content-type
    let req = Request::builder()
        .method(Method::GET)
        .uri("/status")
        .body(())
        .unwrap();
    let resp = handle_request(req, Arc::clone(&coordinator), None, Arc::clone(&phase))
        .await
        .unwrap();
    let ct = resp.headers().get("Content-Type").unwrap();
    assert_eq!(ct, "application/json");
}

#[tokio::test]
async fn test_startup_routing_flips_with_phase() {
    let (_tmp, coordinator) = create_test_coordinator();
    let phase = serving_phase();

    let make_req = || {
        Request::builder()
            .method(Method::GET)
            .uri("/startup")
            .body(())
            .unwrap()
    };

    let resp = handle_request(
        make_req(),
        Arc::clone(&coordinator),
        None,
        Arc::clone(&phase),
    )
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    phase.set(ServerPhase::Propagating);
    let resp = handle_request(
        make_req(),
        Arc::clone(&coordinator),
        None,
        Arc::clone(&phase),
    )
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
}
