//! compio-based connection handler.
//!
//! Uses `compio::net::TcpStream`'s buffer-ownership read/write API,
//! eliminating epoll from the network data path.
//!
//! All commands are parsed zero-copy from the read buffer and resolved
//! directly via per-thread engine handles — zero channel dispatch, zero
//! cross-thread contention.

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use brr_metrics::CmdTimer;
use brr_protocol::{parse_command, Command, ProtocolVersion, RespValue, VectoredBuf};
use bytes::{Bytes, BytesMut};
use compio::buf::BufResult;
use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, AsyncWriteZerocopy};
use compio::net::TcpStream;
use futures::future::join_all;

use super::scheduling::CommandBudget;
use super::thread_state::ThreadState;
use crate::resp_protocol_server::commands::{
    cmd_kind, execute_single, MAX_CONCURRENT_OPS_PER_CONNECTION,
};
use crate::resp_protocol_server::ServerState;

/// A frame handled outside the concurrent command executor: HELLO (which
/// mutates per-connection protocol state) and parse errors (which have no
/// command to execute). Parsing defers it instead of serializing it inline so
/// its reply lands in submission order relative to the commands around it, and
/// so a HELLO protocol switch applies only to it and later commands — not to
/// earlier commands already serialized under the previous protocol.
enum InlineFrame {
    Hello {
        version: Option<u32>,
    },
    /// The error reply text, error code included (see `CommandError::reply_text`).
    Error(String),
}

/// The next client ID to hand out. Like Valkey's `server.next_client_id`, IDs
/// are unique for the life of the process, start at 1 and only increase.
static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);

/// Assign the ID a new connection reports in its `HELLO` reply.
fn next_client_id() -> u64 {
    NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed)
}

/// Handle a single client connection using compio IO.
///
/// Uses compio's `read(buf) -> BufResult<usize, buf>` ownership API.
///
/// Commands are parsed zero-copy from the read buffer and resolved
/// directly on this thread via per-thread handles.
///
/// # Drain semantics
///
/// On every iteration we re-check the lifecycle phase before reading. Once
/// the phase starts withdrawing local routing, the connection remains usable
/// but command routing switches to draining semantics in `execute_single`.
/// When the phase starts force-closing connections, idle reads are woken and
/// the connection exits promptly. A connection mid-command finishes the current
/// pipeline batch, flushes the response, and only then sees the phase check at
/// the top of the next loop iteration.
pub async fn handle_connection_uring(
    state: Arc<ServerState>,
    mut stream: TcpStream,
    thread_state: Rc<ThreadState>,
) -> anyhow::Result<()> {
    let client_id = next_client_id();
    let mut parse_buf = BytesMut::with_capacity(4096);
    let mut response_buf = VectoredBuf::new();

    // Reusable read buffer — owned by us, lent to the kernel during reads.
    // compio recvs into the buffer from offset 0 and reports `n` bytes read;
    // we only ever consume `read_vec[..n]`, so the buffer can be reused across
    // reads without resetting its length.
    //
    // 16 KiB rather than 8 KiB: on a 9001-MTU network the TCP MSS is about
    // 8949 bytes, so an 8 KiB buffer split every full-size segment across two
    // reads, and a client pipeline over 8 KiB always became two batches — the
    // second one carrying the first's processing time and queued behind other
    // connections before it could even be read. 16 KiB takes a full jumbo
    // segment or a ~270-command GET pipeline in one read. Cost: 8 KiB more per
    // connection, up to 80 MB at the 10,000-connection cap.
    let mut read_vec = vec![0u8; READ_BUFFER_SIZE];

    // When the first byte of the frames currently buffered in `parse_buf`
    // arrived, i.e. the start of the pipeline batch being assembled, for
    // `connection.pipeline_duration_seconds`. `None` while `parse_buf` is
    // empty, so the next read starts a fresh batch. Survives read cycles that
    // only add to a partial frame, so a batch whose bytes straddle several
    // reads is timed from the read that opened it, not the one that closed it.
    let mut pipeline_first_byte: Option<quanta::Instant> = None;

    // Enroll once for force-close wakeups. We pin the `Notified` future outside
    // the loop and reuse it across iterations: this avoids waker
    // register/unregister churn that would otherwise hit every read cycle.
    // After `enable()` the waker is parked in the Notify wait list and
    // `notify_waiters()` wakes us no matter where in the loop we're parked.
    // Polling the same future again is just an atomic load.
    //
    // The signal is this thread's force-close `Notify`, fired by the thread's
    // own accept loop once it polls `ForceClose`. Firing is therefore
    // same-thread — a plain local task-schedule — so the wakeup is never
    // dropped, unlike a signal fired from the control-plane runtime.
    let force_close_signal = super::local_force_close_signal();
    let force_close_future = force_close_signal.notified();
    tokio::pin!(force_close_future);
    if force_close_future.as_mut().enable() {
        // ForceClose was already triggered before we registered.
        shutdown_for_drain(&mut stream).await;
        return Ok(());
    }

    loop {
        // Force-close check: between command batches is where we close
        // remaining connections after the drain budget expires. A connection
        // currently flushing a response reaches here only after that flush, so
        // we never abort mid-write.
        if state.server_phase.get().force_closes_connections() {
            shutdown_for_drain(&mut stream).await;
            return Ok(());
        }

        // Read from the socket. compio takes ownership of the buffer and
        // returns it alongside the result. When force-close or timeout wins,
        // the read future is dropped; compio's cancel-on-drop submits an
        // ASYNC_CANCEL for the in-flight recv, so the runtime is not left
        // holding the fd until the peer eventually sends data or closes.
        let (result, returned_buf) = match read_from_stream(
            &mut stream,
            read_vec,
            state.read_timeout,
            force_close_future.as_mut(),
        )
        .await?
        {
            ReadOutcome::Read(pair) => pair,
            ReadOutcome::ForceClose => {
                shutdown_for_drain(&mut stream).await;
                return Ok(());
            }
        };

        read_vec = returned_buf;
        let n = result?;

        if n == 0 {
            return Ok(());
        }

        // Stamp the read completion — the earliest this thread can observe the
        // bytes — before any parsing work. This is the batch's first-byte time
        // unless an earlier read already opened the batch with a partial frame.
        let read_at = quanta::Instant::now();
        let first_byte_at = *pipeline_first_byte.get_or_insert(read_at);

        // Copy kernel data into the parse buffer.
        parse_buf.extend_from_slice(&read_vec[..n]);

        // Guard against unbounded buffer growth from partial RESP frames.
        if parse_buf.len() > state.max_read_buffer_size {
            return Err(anyhow::anyhow!(
                "client read buffer exceeded limit ({} > {})",
                parse_buf.len(),
                state.max_read_buffer_size,
            ));
        }

        // Load topology once per read cycle.
        let topology = state.topology_manager.current();

        // Snapshot the current storage-manager access facade once per read cycle.
        let stores = thread_state.keyspace_access();

        // Drain the read buffer: parse commands zero-copy, execute in
        // bounded concurrent batches, then advance the buffer. Track how many
        // commands this read cycle carried — the pipeline depth the server saw
        // for this read — to publish as `connection.commands_per_read`.
        let mut commands_this_read = 0usize;
        // Keep the fairness budget across parse/drain iterations. A command
        // or back-pressure flush that actually suspends resets it naturally.
        let mut command_budget = CommandBudget::new(state.scheduling.commands_per_yield);
        let mut consumed_any_this_read = false;
        // Every command produces a reply, so a counted cycle replaces this
        // with the final flush's kernel-accept timestamp before recording.
        let mut last_reply_at = read_at;
        loop {
            // Parse as many complete commands as possible from the buffer.
            // Commands borrow directly from parse_buf (zero-copy keys).
            let mut commands: Vec<Command<'_>> = Vec::with_capacity(state.max_pipeline_depth);
            let mut total_consumed = 0;

            // A HELLO or parse error is handled after the commands parsed
            // before it, so it stops accumulation and is serialized once the
            // preceding commands' replies are written (see `InlineFrame`).
            let mut inline: Option<InlineFrame> = None;
            while commands.len() < state.max_pipeline_depth {
                match parse_command(&parse_buf[total_consumed..]) {
                    Some((Ok(Command::Hello { version }), consumed)) => {
                        total_consumed += consumed;
                        inline = Some(InlineFrame::Hello { version });
                        break;
                    }
                    Some((Ok(cmd), consumed)) => {
                        commands.push(cmd);
                        total_consumed += consumed;
                    }
                    Some((Err(e), consumed)) => {
                        total_consumed += consumed;
                        inline = Some(InlineFrame::Error(e.reply_text()));
                        break;
                    }
                    None => break, // Incomplete frame — need more data.
                }
            }

            if commands.is_empty() && inline.is_none() && total_consumed == 0 {
                break;
            }

            commands_this_read += commands.len();

            // Execute pipelined commands in chunks. A depth-1 chunk is
            // awaited directly; deeper chunks go through `join_all`, which
            // polls every command future in submission order on its first
            // poll. Either way, commands that need no I/O or waiting
            // (page-cache-resident GETs, PING/ECHO, bloom/index misses)
            // complete inside that first poll — no executor task nodes, no
            // per-future waker bookkeeping, no spawn. Commands that suspend
            // resume exactly where they left off (their io_uring submissions
            // batch into one SQ flush), so a cache miss never repeats lookup
            // work or knocks neighbouring resident reads off the inline
            // path. Results come back in submission order; one boxed slice
            // per multi-command chunk is the only allocation.
            //
            // Chunking bounds how many read-limiter permits one connection
            // holds at a time. It also keeps the chunk under futures-util's
            // `JoinAll` small-path threshold (30): at or below it, futures
            // live inline in a pinned slice; above it, `join_all` silently
            // degrades to a `FuturesOrdered` collect — the task-node overhead
            // this path exists to avoid. The `batch_execution` benches gate
            // both properties.
            //
            // Inlining stops at depth 1 deliberately: a `join!`-style
            // inline join for deeper chunks would reserve chunk_len ×
            // ~1.1 KiB inside every connection task's state machine (sized
            // for its largest await point, idle connections included), while
            // `join_all`'s boxed slice exists only while a chunk is in
            // flight.
            let state_ref = &state;
            let topology_ref = &topology;
            let stores_ref = stores.as_ref();
            for chunk in commands.chunks(MAX_CONCURRENT_OPS_PER_CONNECTION) {
                command_budget
                    .run_chunk(chunk.len(), async {
                        if let [cmd] = chunk {
                            // Depth-1 batch: no slice allocation or join machinery.
                            // Start timing after any voluntary fairness wait.
                            let _timer = CmdTimer::new(cmd_kind(cmd));
                            execute_single(state_ref, topology_ref, cmd, stores_ref)
                                .await
                                .serialize(&mut response_buf);
                        } else {
                            let responses = join_all(chunk.iter().map(|cmd| async move {
                                let _timer = CmdTimer::new(cmd_kind(cmd));
                                execute_single(state_ref, topology_ref, cmd, stores_ref).await
                            }))
                            .await;
                            for resp in responses {
                                resp.serialize(&mut response_buf);
                            }
                        }
                    })
                    .await;
            }

            // Serialize the deferred HELLO / parse-error reply now — after
            // every preceding command's reply. For HELLO, the protocol switch
            // is applied here so it affects this and later replies but not the
            // earlier commands already serialized above under the old protocol.
            match inline {
                None => {}
                Some(InlineFrame::Error(reply)) => {
                    RespValue::error(reply).serialize(&mut response_buf);
                }
                Some(InlineFrame::Hello { version }) => match version {
                    // A bare HELLO keeps the current protocol, as Valkey's
                    // helloCommand switches only when a version is given.
                    Some(2 | 3) | None => {
                        let protocol = match version {
                            Some(3) => ProtocolVersion::Resp3,
                            Some(_) => ProtocolVersion::Resp2,
                            None => response_buf.protocol(),
                        };
                        response_buf.set_protocol(protocol);
                        build_hello_response(protocol, client_id, &state)
                            .serialize(&mut response_buf);
                    }
                    Some(_) => {
                        // Unreachable in practice — the command parser rejects
                        // versions other than 2/3 — but handled defensively
                        // without switching protocol.
                        RespValue::error("NOPROTO unsupported protocol version")
                            .serialize(&mut response_buf);
                    }
                },
            }

            // Advance past all consumed bytes.
            let _ = parse_buf.split_to(total_consumed);
            consumed_any_this_read |= total_consumed > 0;

            // Back-pressure: flush when output buffer exceeds limit.
            if response_buf.len() >= state.client_output_buffer_limit {
                let segments = response_buf.take_segments();
                last_reply_at = command_budget
                    .wait_for(flush_vectored(
                        &mut stream,
                        segments,
                        state.zerocopy_flush_threshold,
                        state.client_stall_timeout,
                        "stalled client: output buffer full, write timeout",
                    ))
                    .await?;
            }
        }

        // Flush remaining responses.
        if !response_buf.is_empty() {
            let segments = response_buf.take_segments();
            last_reply_at = flush_vectored(
                &mut stream,
                segments,
                state.zerocopy_flush_threshold,
                state.write_timeout,
                "slow reader: write timeout",
            )
            .await?;
        }

        // Record the read cycle now that it is fully drained and flushed. Only
        // count cycles that carried commands, so `connection.flushes` divided by
        // `connection.read_cycles` reads as flushes per client pipeline, and so
        // the pipeline-duration histogram has exactly one sample per counted
        // read cycle. Each flush returns the timestamp when its last reply byte
        // was accepted by the kernel. On the zero-copy path this precedes the
        // final buffer-release wait, which can include peer-ACK latency. Keep
        // the final flush's timestamp even when it was a back-pressure flush
        // and no responses remained for the end-of-cycle flush.
        if commands_this_read > 0 {
            brr_metrics::get().connection_read_cycles.increment(1);
            brr_metrics::connection::record_commands_per_read(commands_this_read);
            brr_metrics::connection::record_pipeline_duration(
                last_reply_at.duration_since(first_byte_at).as_secs_f64(),
            );
        }

        pipeline_first_byte = next_pipeline_first_byte(
            parse_buf.is_empty(),
            consumed_any_this_read,
            read_at,
            first_byte_at,
        );
    }
}

/// The first-byte mark to carry into the next read cycle, for
/// `connection.pipeline_duration_seconds`.
///
/// Every cycle drains all complete frames, so anything left in `parse_buf` is
/// a partial frame: if this cycle consumed something, that frame began in this
/// read (the frame before it completed here, which it could only do with this
/// read's bytes); if it consumed nothing, the buffer is still the same partial
/// frame and keeps its original mark. An empty buffer means the next read opens
/// a fresh batch.
fn next_pipeline_first_byte(
    parse_buf_empty: bool,
    consumed_any_this_read: bool,
    read_at: quanta::Instant,
    first_byte_at: quanta::Instant,
) -> Option<quanta::Instant> {
    if parse_buf_empty {
        None
    } else if consumed_any_this_read {
        Some(read_at)
    } else {
        Some(first_byte_at)
    }
}

async fn shutdown_for_drain(stream: &mut TcpStream) {
    // compio closes the fd from Drop, but that close is submitted through the
    // runtime. SHUT_WR (compio's `shutdown`) gives clients a prompt EOF after
    // any flushed response bytes when a force-close exit wins the read loop.
    let _ = stream.shutdown().await;
}

enum ReadOutcome {
    Read((std::io::Result<usize>, Vec<u8>)),
    ForceClose,
}

/// Perform a single `read` on the stream, racing it against the server
/// force-close signal and an optional idle `timeout`.
///
/// On the read branch the buffer comes back in the [`BufResult`] so the caller
/// can reuse it. On the force-close/timeout branches the read future is dropped
/// without awaiting: compio's cancel-on-drop submits an `ASYNC_CANCEL` for the
/// in-flight recv and owns the op (and its buffer) until completion, so the fd
/// is not pinned by an orphaned read. Those branches end the connection, so the
/// buffer does not need to be recovered.
async fn read_from_stream<D>(
    stream: &mut TcpStream,
    buf: Vec<u8>,
    timeout: Option<Duration>,
    force_close_future: Pin<&mut D>,
) -> anyhow::Result<ReadOutcome>
where
    D: Future<Output = ()> + ?Sized,
{
    let read = stream.read(buf);
    tokio::pin!(read);

    match timeout {
        Some(t) => {
            let timer = compio::time::sleep(t);
            tokio::pin!(timer);
            tokio::select! {
                biased;
                _ = force_close_future => Ok(ReadOutcome::ForceClose),
                BufResult(res, buf) = read.as_mut() => Ok(ReadOutcome::Read((res, buf))),
                _ = timer.as_mut() => Err(anyhow::anyhow!("idle client: read timeout")),
            }
        }
        None => {
            tokio::select! {
                biased;
                _ = force_close_future => Ok(ReadOutcome::ForceClose),
                BufResult(res, buf) = read.as_mut() => Ok(ReadOutcome::Read((res, buf))),
            }
        }
    }
}

/// Build the HELLO response for connection `client_id`, now on `protocol`.
///
/// The fields and their order are Valkey's `helloCommand`: `server`,
/// `version`, `proto`, `id`, `mode`, `role`, `modules`, then
/// `availability_zone` when this node has one, as Valkey 9.2 sends it. A map
/// on both protocols: RESP3 clients get a `%` frame and RESP2 clients a flat
/// array of key-value pairs.
fn build_hello_response(
    protocol: ProtocolVersion,
    client_id: u64,
    state: &ServerState,
) -> RespValue {
    let proto_num = match protocol {
        ProtocolVersion::Resp2 => 2,
        ProtocolVersion::Resp3 => 3,
    };

    let mut entries = vec![
        (
            RespValue::bulk(&b"server"[..]),
            RespValue::bulk(&b"brr"[..]),
        ),
        (
            RespValue::bulk(&b"version"[..]),
            RespValue::bulk(env!("CARGO_PKG_VERSION")),
        ),
        (
            RespValue::bulk(&b"proto"[..]),
            RespValue::Integer(proto_num),
        ),
        (
            RespValue::bulk(&b"id"[..]),
            // IDs come from a counter that starts at 1, so this never
            // saturates in practice.
            RespValue::Integer(i64::try_from(client_id).unwrap_or(i64::MAX)),
        ),
        (
            RespValue::bulk(&b"mode"[..]),
            RespValue::bulk(&b"cluster"[..]),
        ),
        (
            RespValue::bulk(&b"role"[..]),
            RespValue::bulk(&b"master"[..]),
        ),
        // brr loads no modules.
        (RespValue::bulk(&b"modules"[..]), RespValue::array(vec![])),
    ];
    if let Some(zone) = &state.availability_zone {
        entries.push((
            RespValue::bulk(&b"availability_zone"[..]),
            RespValue::bulk(zone.clone()),
        ));
    }
    RespValue::Map(entries)
}

/// Write all segments to the stream using vectored I/O (`writev`).
///
/// compio's [`write_vectored_all`](compio::io::AsyncWriteExt::write_vectored_all)
/// takes the `Vec<Bytes>` directly (each `Bytes` is a stable `IoBuf`, and
/// `Vec<T: IoBuf>` is an `IoVectoredBuf`) and loops over partial writes
/// internally, so no manual iovec table or partial-write reassembly is needed.
///
/// Linux `UIO_MAXIOV` — maximum number of iovecs per `writev` call.
const IOV_MAX: usize = 1024;

/// Bytes one socket read can deliver; see the comment at `read_vec` in
/// [`handle_connection_uring`] for why 16 KiB.
const READ_BUFFER_SIZE: usize = 16 * 1024;

/// Return the final send-completion timestamp, before any subsequent zero-copy
/// buffer-release wait. The future still waits for buffer release before returning.
async fn flush_vectored<W: AsyncWrite + AsyncWriteZerocopy>(
    stream: &mut W,
    segments: Vec<Bytes>,
    zerocopy_threshold: Option<usize>,
    timeout: Duration,
    timeout_msg: &str,
) -> anyhow::Result<quanta::Instant> {
    // Count every flush here — the single choke point for both the mid-batch
    // back-pressure flush and the end-of-cycle flush (and any future caller).
    // `connection.zerocopy_flushes` remains the subset that takes the SEND_ZC
    // path below.
    brr_metrics::get().connection_flushes.increment(1);

    let total_len: usize = segments.iter().map(Bytes::len).sum();

    // If segment count exceeds IOV_MAX, consolidate into a single buffer.
    // This is rare (requires >500-key MGET in a single flush) and avoids
    // EINVAL from the kernel on an oversized iovec array.
    if segments.len() > IOV_MAX {
        let mut flat = Vec::with_capacity(total_len);
        for seg in &segments {
            flat.extend_from_slice(seg);
        }
        return write_all_with_timeout(stream, flat, timeout, timeout_msg).await;
    }

    // Large flushes go through io_uring zero-copy send, when enabled.
    if zerocopy_threshold.is_some_and(|threshold| total_len >= threshold) {
        return flush_vectored_zerocopy(stream, segments, total_len, timeout, timeout_msg).await;
    }

    match compio::time::timeout(timeout, stream.write_vectored_all(segments)).await {
        Ok(BufResult(result, _segments)) => {
            result?;
            Ok(quanta::Instant::now())
        }
        // Timeout: the write future is dropped, compio cancels the in-flight
        // send and reclaims the buffer; the connection is torn down by the
        // error, so the segments do not need to be recovered.
        Err(_elapsed) => Err(anyhow::anyhow!("{timeout_msg}")),
    }
}

/// Flush `segments` with an io_uring zero-copy vectored send (`SEND_ZC`).
///
/// The kernel sends directly from the `Bytes` pages, so they must stay alive
/// until the buffer-release notification fires — which is exactly what awaiting
/// the future returned alongside the result does; awaiting it also hands the
/// `Vec<Bytes>` back so a partial send's tail can be reassembled. `SEND_ZC` can
/// report a short count; the (rare) remainder is finished with an ordinary
/// `write_all`. The returned timestamp marks the final send completion, even
/// though the future also waits for the zero-copy buffers to be released.
async fn flush_vectored_zerocopy<W: AsyncWrite + AsyncWriteZerocopy>(
    stream: &mut W,
    segments: Vec<Bytes>,
    total_len: usize,
    timeout: Duration,
    timeout_msg: &str,
) -> anyhow::Result<quanta::Instant> {
    let send = stream.write_zerocopy_vectored(segments);
    let BufResult(result, buffer_ready) = match compio::time::timeout(timeout, send).await {
        Ok(pair) => pair,
        // Timeout: drop the send future; compio cancels the in-flight SEND_ZC
        // and keeps the pages alive until that completes. The connection is
        // torn down by the error, so the segments need not be recovered.
        Err(_elapsed) => return Err(anyhow::anyhow!("{timeout_msg}")),
    };
    let written = result?;
    let sent_at = quanta::Instant::now();

    // Record zero-copy engagement through the metrics facade (a no-op when
    // metrics are disabled). `written` is the count actually transmitted by
    // SEND_ZC; any short-send tail below is finished with an ordinary write and
    // is intentionally not counted here. Flushes that take the ordinary path
    // never reach this function, so a non-zero count is proof the zero-copy
    // path engaged.
    let metrics = brr_metrics::get();
    metrics.connection_zerocopy_flushes.increment(1);
    metrics
        .connection_zerocopy_flush_bytes
        .increment(written as u64);

    // Wait for the kernel to finish with (release) the buffers before we may
    // touch or drop them; this resolves to the original `Vec<Bytes>`.
    //
    // Bound this wait by `timeout`, like every other flush phase. The release
    // notification only fires once the kernel is done referencing the pages,
    // which for TCP zero-copy is gated on the peer ACKing the data — a dead or
    // unresponsive peer could otherwise park us here for minutes (TCP RTO),
    // well past the `client_stall_timeout`/`write_timeout` contract, and while
    // parked the task cannot observe a drain `ForceClose`. On timeout we drop
    // `buffer_ready`; compio's cancel-on-drop submits an ASYNC_CANCEL and keeps
    // the `Bytes` pages owned by the in-flight op until the kernel releases
    // them, so abandoning the wait stays memory-safe.
    let segments = match compio::time::timeout(timeout, buffer_ready).await {
        Ok(segments) => segments,
        Err(_elapsed) => return Err(anyhow::anyhow!("{timeout_msg}")),
    };

    if written >= total_len {
        return Ok(sent_at);
    }

    // Partial send: assemble the unsent tail and finish with an ordinary write.
    let mut remaining = Vec::with_capacity(total_len - written);
    let mut skip = written;
    for seg in &segments {
        if skip >= seg.len() {
            skip -= seg.len();
        } else {
            remaining.extend_from_slice(&seg[skip..]);
            skip = 0;
        }
    }
    write_all_with_timeout(stream, remaining, timeout, timeout_msg).await
}

async fn write_all_with_timeout<W: AsyncWrite>(
    stream: &mut W,
    buf: Vec<u8>,
    timeout: Duration,
    timeout_msg: &str,
) -> anyhow::Result<quanta::Instant> {
    match compio::time::timeout(timeout, stream.write_all(buf)).await {
        Ok(BufResult(result, _buf)) => {
            result?;
            Ok(quanta::Instant::now())
        }
        Err(_elapsed) => Err(anyhow::anyhow!("{timeout_msg}")),
    }
}

#[cfg(test)]
mod tests;
