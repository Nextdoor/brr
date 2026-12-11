//! Shared harness for the connection-level fuzz targets.
//!
//! Both targets (`connection`, empty coordinator; `connection_data`, populated
//! coordinator) feed arbitrary byte streams through the *real* production
//! connection handler over a compio loopback socket, under a fuzzer-chosen
//! `ServerState` config. This module holds everything they have in common:
//! the input encoding, the config derivation, the per-thread harness, and the
//! connection-driving loop. Only coordinator provisioning differs per target.
//!
//! Compiled into each target binary via `#[path] mod` — cargo-fuzz treats
//! every file listed as a `[[bin]]` as a target, so shared code lives here as
//! a plain sibling module instead.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use brr_server::resp_protocol_server::fuzz_support::{
    handle_connection_uring, make_thread_state, ThreadState,
};
use brr_server::resp_protocol_server::{SchedulingConfig, ServerState};
use brr_server::server_phase::{PhaseCell, ServerPhase};
use brr_server::topology::TopologyManager;
use brr_storage::test_support::no_poll_coordinator;
use brr_storage::Coordinator;
use compio::buf::BufResult;
use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use compio::net::{TcpListener, TcpStream};

/// Hard ceiling on the byte stream forwarded to the server, bounding
/// per-iteration work. Large enough that the larger seeds (and the configs that
/// only bite above the buffer thresholds) are reachable.
pub const MAX_INPUT: usize = 64 * 1024;

/// Upper bound on the number of separate writes per iteration. Without it, a
/// `chunk_cap` of 1 on a 64 KiB stream would issue 64 K socket writes and the
/// iteration would crawl. When the cap would be exceeded, the effective chunk
/// size grows so the write count stays bounded (fine-grained fragmentation is
/// preserved for the small inputs where it is cheap).
pub const MAX_WRITES: usize = 1024;

/// Read-limiter permits for the per-thread state (fixed: the per-thread access
/// facade is built once and reused across iterations).
pub const MAX_CONCURRENT_READS: usize = 128;

/// Bounds how long a single iteration waits on the server/reader tasks. The
/// handler's own read/write/stall timeouts are shorter, so this only fires if
/// something is genuinely wedged.
pub const IO_TIMEOUT: Duration = Duration::from_secs(5);

/// Number of config selector bytes preceding the raw RESP stream.
pub const SELECTOR_BYTES: usize = 5;

/// Fuzzer input: five config selectors followed by the raw RESP byte stream.
///
/// Split by hand rather than `#[derive(Arbitrary)]`: `arbitrary`'s
/// `Vec<u8>::arbitrary_take_rest` does **not** consume the tail verbatim — it
/// reads a continuation byte before every element and stops at the first even
/// one. RESP frames begin with `*` (0x2a, even), so under the derive every
/// committed seed decoded to an *empty* stream (the connection was never
/// driven), and dictionary tokens spliced into the stream were mangled the
/// same way. The manual split keeps seed files plain RESP (just a 5-byte
/// prefix) and lets the dictionary apply directly.
pub struct ConnInput<'a> {
    chunk_sel: u8,
    pipeline_sel: u8,
    output_buf_sel: u8,
    read_buf_sel: u8,
    zerocopy_sel: u8,
    stream: &'a [u8],
}

/// Connection limits derived from the fuzzer's selector bytes.
struct RunConfig {
    chunk_cap: usize,
    max_pipeline_depth: usize,
    client_output_buffer_limit: usize,
    max_read_buffer_size: usize,
    zerocopy_flush_threshold: Option<usize>,
}

impl<'a> ConnInput<'a> {
    /// Splits `data` into selectors + stream; `None` when no stream bytes
    /// remain (nothing to send).
    pub fn parse(data: &'a [u8]) -> Option<Self> {
        if data.len() <= SELECTOR_BYTES {
            return None;
        }
        let (sel, stream) = data.split_at(SELECTOR_BYTES);
        Some(Self {
            chunk_sel: sel[0],
            pipeline_sel: sel[1],
            output_buf_sel: sel[2],
            read_buf_sel: sel[3],
            zerocopy_sel: sel[4],
            stream,
        })
    }

    fn config(&self) -> RunConfig {
        RunConfig {
            // 1 .. 65536 — byte-by-byte through whole-stream.
            chunk_cap: 1usize << (self.chunk_sel % 17),
            // 1 .. 256 — straddles the join chunk size (16) and prod default (64).
            max_pipeline_depth: 1 + self.pipeline_sel as usize,
            // 16 B .. 256 KiB — straddles the prod default (128 KiB).
            client_output_buffer_limit: 16usize << (self.output_buf_sel % 15),
            // 64 B .. 64 KiB — straddles the prod default (64 KiB).
            max_read_buffer_size: 64usize << (self.read_buf_sel % 11),
            // None (disabled) ~1/5 of the time, else 1 B .. 32 KiB (prod 16 KiB).
            zerocopy_flush_threshold: if self.zerocopy_sel % 5 == 0 {
                None
            } else {
                Some(1usize << (self.zerocopy_sel % 16))
            },
        }
    }
}

/// Per-thread harness: one compio runtime, the shared coordinator/topology, and
/// one per-thread access facade — all created once and reused across iterations.
/// Only the `ServerState` (cheap: Arc clones + primitives) is rebuilt per input
/// so each connection runs under the fuzzer-chosen config.
///
/// Reusing the runtime (compio `block_on` takes `&self`) and the per-thread
/// state keeps each iteration to just the loopback connection, instead of
/// rebuilding an io_uring ring every time. The per-thread state is *not* rebuilt
/// per iteration: that would re-register an access worker on the coordinator
/// every run and grow its pending-worker list without bound.
pub struct Harness {
    coordinator: Arc<Coordinator>,
    topology: Arc<TopologyManager>,
    thread_state: Rc<ThreadState>,
    // Declared last so it is dropped last: the others are torn down while the
    // runtime is still alive.
    rt: compio::runtime::Runtime,
}

impl Harness {
    /// Builds the per-thread harness. `provision` runs against the fresh
    /// coordinator before the per-thread engine handles open — a no-op closure
    /// gives the empty-coordinator harness (data commands miss), a populating
    /// one gives real keyspaces to read. It runs outside the compio runtime,
    /// so it may spin up its own Tokio runtime for async setup.
    pub fn new(data_dir: PathBuf, provision: impl FnOnce(&Arc<Coordinator>)) -> Self {
        let coordinator = Arc::new(no_poll_coordinator(data_dir));
        provision(&coordinator);
        let rt = compio::runtime::Runtime::new().expect("build compio runtime");
        let (topology, thread_state) = rt.block_on(async {
            // Opens one engine handle per provisioned keyspace (zero for the
            // empty harness) — needs the compio context for io_uring readers.
            let thread_state = make_thread_state(&coordinator, MAX_CONCURRENT_READS)
                .await
                .expect("open initial keyspace handles");
            let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
            let topology = TopologyManager::new(None, addr).expect("build topology manager");
            (topology, thread_state)
        });
        Self {
            coordinator,
            topology,
            thread_state,
            rt,
        }
    }

    pub fn run(&self, input: &ConnInput) {
        let stream = &input.stream[..input.stream.len().min(MAX_INPUT)];
        let cfg = input.config();
        let chunks = split_into_writes(stream, cfg.chunk_cap);
        let state = self.build_state(&cfg);
        let thread_state = Rc::clone(&self.thread_state);
        self.rt.block_on(drive(state, thread_state, chunks));
    }

    fn build_state(&self, cfg: &RunConfig) -> Arc<ServerState> {
        Arc::new(ServerState {
            coordinator: Arc::clone(&self.coordinator),
            topology_manager: Arc::clone(&self.topology),
            metrics: brr_metrics::get(),
            shard_id: 0,
            local_node_id: None,
            availability_zone: None,
            // Generous, fixed timeouts: with the concurrent reader the handler
            // never legitimately stalls, so timeouts would only fire spuriously
            // and waste iterations. The timeout *paths* are not the target here.
            write_timeout: Duration::from_secs(2),
            read_timeout: Some(Duration::from_secs(2)),
            max_pipeline_depth: cfg.max_pipeline_depth,
            client_output_buffer_limit: cfg.client_output_buffer_limit,
            client_stall_timeout: Duration::from_secs(2),
            max_read_buffer_size: cfg.max_read_buffer_size,
            max_concurrent_reads_per_thread: MAX_CONCURRENT_READS,
            zerocopy_flush_threshold: cfg.zerocopy_flush_threshold,
            scheduling: SchedulingConfig::default(),
            started_at: Instant::now(),
            server_phase: Arc::new(PhaseCell::new(ServerPhase::Serving)),
        })
    }
}

/// Split the byte stream into a sequence of socket writes of at most `chunk_cap`
/// bytes each. The effective chunk size is raised if needed so the write count
/// stays under [`MAX_WRITES`] (so a tiny `chunk_cap` on a large stream does not
/// turn into tens of thousands of syscalls). Chunks partition the stream exactly
/// — no bytes dropped, duplicated, or empty.
fn split_into_writes(data: &[u8], chunk_cap: usize) -> Vec<Vec<u8>> {
    if data.is_empty() {
        return Vec::new();
    }
    let cap = chunk_cap.max(data.len().div_ceil(MAX_WRITES)).max(1);
    data.chunks(cap).map(<[u8]>::to_vec).collect()
}

/// Drive one connection: spawn the real handler on the server side, connect a
/// client, stream the (chunked) input while draining responses, then signal EOF
/// and wait for the handler to finish.
async fn drive(state: Arc<ServerState>, thread_state: Rc<ThreadState>, chunks: Vec<Vec<u8>>) {
    let listener = match TcpListener::bind(loopback()).await {
        Ok(l) => l,
        Err(_) => return,
    };
    let addr = match listener.local_addr() {
        Ok(a) => a,
        Err(_) => return,
    };

    let server = compio::runtime::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            // Both Ok and Err are fine — we only care about panics, which
            // propagate out of the spawned task and abort the fuzzer.
            let _ = handle_connection_uring(state, stream, thread_state).await;
        }
    });

    let client = match TcpStream::connect(addr).await {
        Ok(c) => c,
        Err(_) => {
            let _ = compio::time::timeout(IO_TIMEOUT, server).await;
            return;
        }
    };
    // Owned halves: read on one, write+shutdown on the other (shared fd).
    let (mut read_half, mut write_half) = client.into_split();

    // Drain responses so the server can flush large outputs without stalling on
    // a full socket buffer.
    let reader = compio::runtime::spawn(async move {
        let mut buf = vec![0u8; 8192];
        loop {
            let BufResult(res, returned) = read_half.read(buf).await;
            buf = returned;
            match res {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
    });

    for chunk in chunks {
        let BufResult(res, _) = write_half.write_all(chunk).await;
        if res.is_err() {
            // Server closed the connection (limit exceeded / timeout / error).
            break;
        }
    }
    // Half-close the write side so the server observes EOF after the last byte.
    let _ = write_half.shutdown().await;

    let _ = compio::time::timeout(IO_TIMEOUT, server).await;
    let _ = compio::time::timeout(IO_TIMEOUT, reader).await;
}

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}
