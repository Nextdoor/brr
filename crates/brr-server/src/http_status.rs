//! HTTP status server for health checks.
//!
//! The `HttpStatusServer` provides HTTP endpoints for operational monitoring,
//! separate from the RESP data plane. This enables integration with:
//! - Kubernetes liveness and readiness probes
//! - Load balancer health checks
//!
//! # Endpoints
//!
//! - `GET /health` - Liveness probe (always 200 if server is running)
//! - `GET /startup` - Readiness probe (200 while serving; 503 otherwise)
//! - `GET /status` - Detailed JSON status of all keyspaces
//! - `GET /debug/pprof/profile` - CPU profile (pprof protobuf, requires `profiling` feature)
//! - `GET /debug/pprof/heap` - Heap profile (gzipped pprof protobuf, requires `profiling` feature)
//!
//! # Architecture
//!
//! ```text
//! HttpStatusServer
//!     └── Coordinator (reads aggregate status)
//! ```

use brr_metrics::PrometheusHandle;
use brr_storage::Coordinator;

use std::convert::Infallible;
use std::sync::Arc;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tracing::{debug, error, info};

use crate::config::StatusConfig;
use crate::server_phase::{PhaseCell, ServerPhase};

/// HTTP status server for health checks and metrics.
pub struct HttpStatusServer {
    config: StatusConfig,
    coordinator: Arc<Coordinator>,
    prometheus_handle: Option<PrometheusHandle>,
    server_phase: Arc<PhaseCell>,
}

/// HTTP status server after its listen socket has been bound.
pub struct BoundHttpStatusServer {
    server: HttpStatusServer,
    listener: TcpListener,
}

impl HttpStatusServer {
    /// Create a new HTTP status server.
    pub fn new(
        config: StatusConfig,
        coordinator: Arc<Coordinator>,
        prometheus_handle: Option<PrometheusHandle>,
        server_phase: Arc<PhaseCell>,
    ) -> Self {
        Self {
            config,
            coordinator,
            prometheus_handle,
            server_phase,
        }
    }

    /// Bind the HTTP status listener before spawning the accept loop.
    pub async fn bind(self) -> anyhow::Result<BoundHttpStatusServer> {
        let listener = TcpListener::bind(self.config.bind).await?;
        info!("HTTP status server listening on {}", self.config.bind);

        Ok(BoundHttpStatusServer {
            server: self,
            listener,
        })
    }

    /// Run the HTTP status server.
    ///
    /// This method runs indefinitely, accepting connections and serving requests.
    pub async fn run(self) -> anyhow::Result<()> {
        self.bind().await?.run().await
    }
}

impl BoundHttpStatusServer {
    /// Run the already-bound HTTP status server.
    pub async fn run(self) -> anyhow::Result<()> {
        let Self { server, listener } = self;
        let prom = server.prometheus_handle.clone();

        loop {
            let (stream, addr) = listener.accept().await?;
            let io = TokioIo::new(stream);
            let coordinator = Arc::clone(&server.coordinator);
            let prom = prom.clone();
            let phase = Arc::clone(&server.server_phase);

            tokio::spawn(async move {
                debug!("HTTP connection from {}", addr);
                let service = service_fn(move |req| {
                    let coordinator = Arc::clone(&coordinator);
                    let prom = prom.clone();
                    let phase = Arc::clone(&phase);
                    async move { handle_request(req, coordinator, prom, phase).await }
                });

                if let Err(e) = http1::Builder::new().serve_connection(io, service).await {
                    error!("HTTP connection error: {}", e);
                }
            });
        }
    }
}

/// Handle an incoming HTTP request.
async fn handle_request<B>(
    req: Request<B>,
    coordinator: Arc<Coordinator>,
    prometheus: Option<PrometheusHandle>,
    server_phase: Arc<PhaseCell>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let method = req.method();
    let path = req.uri().path();

    debug!("{} {}", method, path);

    let response = match (method, path) {
        (&Method::GET, "/health") => handle_health(),
        (&Method::GET, "/startup") => handle_startup(server_phase.get()),
        (&Method::GET, "/status") => handle_status(&coordinator),
        (&Method::GET, "/metrics") => handle_metrics(prometheus.as_ref()),
        #[cfg(feature = "profiling")]
        (&Method::GET, "/debug/pprof/profile") => {
            crate::profiling::handle_cpu_profile(req.uri().query()).await
        }
        #[cfg(feature = "profiling")]
        (&Method::GET, "/debug/pprof/heap") => crate::profiling::handle_heap_profile().await,
        _ => not_found(),
    };

    Ok(response)
}

/// Handle GET /health - Liveness probe.
///
/// Always returns 200 as long as the server is running. Liveness is distinct
/// from readiness: a draining pod is still alive (and should stay running
/// until drain completes), it just shouldn't receive new traffic.
fn handle_health() -> Response<Full<Bytes>> {
    Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "text/plain")
        .body(Full::new(Bytes::from("OK")))
        .unwrap()
}

/// Handle GET /startup - Readiness probe.
///
/// Returns 200 only when the server is in [`ServerPhase::Serving`]. The HTTP
/// status server is spawned before `RespProtocolServer::start()` finishes
/// the per-thread readiness handshake, so during the `Starting` window the
/// data plane is not yet accepting; reporting 200 then would race the
/// kubelet into trusting a not-yet-ready pod. Returns 503 in every other
/// phase: `Starting` (not yet up), `Propagating` / `Draining` /
/// `ForceClose` / `Done` (shutting down). The body discloses the phase to
/// make it obvious in `kubectl describe` and probe logs which case we're
/// in.
fn handle_startup(phase: ServerPhase) -> Response<Full<Bytes>> {
    if phase == ServerPhase::Serving {
        Response::builder()
            .status(StatusCode::OK)
            .header("Content-Type", "text/plain")
            .body(Full::new(Bytes::from("OK")))
            .unwrap()
    } else {
        Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .header("Content-Type", "text/plain")
            .body(Full::new(Bytes::from(format!(
                "not ready ({})",
                phase.as_str()
            ))))
            .unwrap()
    }
}

/// Handle GET /status - Detailed status information.
fn handle_status(coordinator: &Coordinator) -> Response<Full<Bytes>> {
    let status = coordinator.status();
    let json = serde_json::to_string_pretty(&status)
        .unwrap_or_else(|e| format!(r#"{{"error": "serialization failed: {e}"}}"#));

    Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "application/json")
        .body(Full::new(Bytes::from(json)))
        .unwrap()
}

/// Handle GET /metrics - Prometheus metrics endpoint.
fn handle_metrics(handle: Option<&PrometheusHandle>) -> Response<Full<Bytes>> {
    match handle {
        Some(h) => Response::builder()
            .status(StatusCode::OK)
            .header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            .body(Full::new(Bytes::from(h.render())))
            .unwrap(),
        None => Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header("Content-Type", "text/plain")
            .body(Full::new(Bytes::from("Metrics disabled")))
            .unwrap(),
    }
}

/// Handle 404 Not Found.
fn not_found() -> Response<Full<Bytes>> {
    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .header("Content-Type", "text/plain")
        .body(Full::new(Bytes::from("Not Found")))
        .unwrap()
}

#[cfg(test)]
mod tests;
