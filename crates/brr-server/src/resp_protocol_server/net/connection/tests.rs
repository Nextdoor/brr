use std::cell::Cell;
use std::future::{poll_fn, Future, Ready};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use compio::buf::{BufResult, IoBuf, IoVectoredBuf};
use compio::io::{AsyncWrite, AsyncWriteZerocopy};

use brr_protocol::{ProtocolVersion, RespValue};

use super::{build_hello_response, flush_vectored, next_pipeline_first_byte, IOV_MAX};
use crate::resp_protocol_server::test_helpers::{default_addr, make_state};
use crate::topology::TopologyManager;

/// The pipeline-duration clock spans every read a batch straddles: a
/// partial frame keeps the mark of the read that opened it, a frame
/// completed this cycle restarts the mark at this read, and an empty
/// buffer clears it.
#[test]
fn pipeline_first_byte_follows_partial_frames_across_reads() {
    let opened = quanta::Instant::now();
    let later = opened + Duration::from_millis(5);

    // Buffer fully drained: the next read starts a fresh batch.
    assert_eq!(next_pipeline_first_byte(true, true, later, opened), None);
    assert_eq!(next_pipeline_first_byte(true, false, later, opened), None);

    // Only part of a frame arrived, nothing consumed: keep the mark of
    // the read that opened the frame.
    assert_eq!(
        next_pipeline_first_byte(false, false, later, opened),
        Some(opened)
    );

    // Frames completed this cycle and a new partial frame trails them:
    // that frame's first byte came in this read.
    assert_eq!(
        next_pipeline_first_byte(false, true, later, opened),
        Some(later)
    );
}

const SEND_DELAY: Duration = Duration::from_millis(2);
const RELEASE_DELAY: Duration = Duration::from_millis(100);

/// Accept bytes at a known time and release zero-copy buffers on a later poll.
/// Separate limits exercise partial ordinary and zero-copy sends.
struct TimedWriter {
    clock: Arc<quanta::Mock>,
    output: Vec<u8>,
    write_limit: usize,
    zerocopy_limit: usize,
    released: Rc<Cell<bool>>,
}

impl TimedWriter {
    fn accept(&mut self, data: &[u8], limit: usize) -> usize {
        let written = data.len().min(limit);
        self.output.extend_from_slice(&data[..written]);
        self.clock.increment(SEND_DELAY);
        written
    }
}

impl AsyncWrite for TimedWriter {
    async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
        let written = self.accept(buf.as_init(), self.write_limit);
        BufResult(Ok(written), buf)
    }

    async fn write_vectored<T: IoVectoredBuf>(&mut self, buf: T) -> BufResult<usize, T> {
        let data: Vec<u8> = buf.iter_slice().flatten().copied().collect();
        let written = self.accept(&data, self.write_limit);
        BufResult(Ok(written), buf)
    }

    async fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }

    async fn shutdown(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl AsyncWriteZerocopy for TimedWriter {
    type BufferReadyFuture<T: IoBuf> = Ready<T>;
    type VectoredBufferReadyFuture<T: IoVectoredBuf> = Pin<Box<dyn Future<Output = T>>>;

    async fn write_zerocopy<T: IoBuf>(
        &mut self,
        _buf: T,
    ) -> BufResult<usize, Self::BufferReadyFuture<T>> {
        unreachable!("connection flushes use vectored zero-copy writes")
    }

    async fn write_zerocopy_vectored<T: IoVectoredBuf>(
        &mut self,
        buf: T,
    ) -> BufResult<usize, Self::VectoredBufferReadyFuture<T>> {
        let data: Vec<u8> = buf.iter_slice().flatten().copied().collect();
        let written = self.accept(&data, self.zerocopy_limit);
        let clock = self.clock.clone();
        let released = self.released.clone();
        let buffer_ready = Box::pin(async move {
            let mut pending = true;
            poll_fn(|cx| {
                if pending {
                    pending = false;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
            clock.increment(RELEASE_DELAY);
            released.set(true);
            buf
        });
        BufResult(Ok(written), buffer_ready)
    }
}

struct FlushTiming {
    sent: Duration,
    finished: Duration,
    released: bool,
}

fn timed_flush(
    segments: Vec<Bytes>,
    threshold: Option<usize>,
    zerocopy_limit: usize,
    write_limit: usize,
) -> FlushTiming {
    let (clock, mock) = quanta::Clock::mock();
    quanta::with_clock(&clock, || {
        brr_testutil::uring::start_compio(async {
            let expected: Vec<u8> = segments
                .iter()
                .flat_map(|segment| segment.iter())
                .copied()
                .collect();
            let mut writer = TimedWriter {
                clock: mock,
                output: Vec::new(),
                write_limit,
                zerocopy_limit,
                released: Default::default(),
            };
            let started = quanta::Instant::now();
            let sent_at = flush_vectored(
                &mut writer,
                segments,
                threshold,
                Duration::from_secs(1),
                "test flush timeout",
            )
            .await
            .unwrap();
            assert_eq!(writer.output, expected, "all reply bytes must be sent");
            FlushTiming {
                sent: sent_at.duration_since(started),
                finished: started.elapsed(),
                released: writer.released.get(),
            }
        })
    })
}

fn reply_segments() -> Vec<Bytes> {
    vec![Bytes::from_static(b"ab"), Bytes::from_static(b"cdef")]
}

#[test]
fn ordinary_flush_timestamp_follows_all_partial_writes() {
    let timing = timed_flush(reply_segments(), None, usize::MAX, 2);
    assert_eq!(timing.sent, SEND_DELAY * 3);
    assert_eq!(timing.finished, timing.sent);
    assert!(!timing.released);
}

#[test]
fn zerocopy_flush_timestamp_precedes_buffer_release() {
    let timing = timed_flush(reply_segments(), Some(1), usize::MAX, usize::MAX);
    assert_eq!(timing.sent, SEND_DELAY);
    assert_eq!(timing.finished, SEND_DELAY + RELEASE_DELAY);
    assert!(
        timing.released,
        "the flush must still await safe buffer release"
    );
}

#[test]
fn partial_zerocopy_flush_timestamp_follows_tail_write() {
    // Accept "abc" via zero-copy, then send the "def" tail in two ordinary
    // writes. The final send time must include the intervening buffer release.
    let timing = timed_flush(reply_segments(), Some(1), 3, 2);
    assert_eq!(timing.sent, SEND_DELAY * 3 + RELEASE_DELAY);
    assert_eq!(timing.finished, timing.sent);
    assert!(timing.released);
}

#[test]
fn consolidated_flush_timestamp_follows_all_partial_writes() {
    // Exceeding IOV_MAX takes the consolidated ordinary-write path even when
    // zero-copy is enabled. 1025 bytes need five writes with this limit.
    let segments = vec![Bytes::from_static(b"x"); IOV_MAX + 1];
    let timing = timed_flush(segments, Some(1), usize::MAX, 256);
    assert_eq!(timing.sent, SEND_DELAY * 5);
    assert_eq!(timing.finished, timing.sent);
    assert!(!timing.released);
}

fn hello_keys(reply: &RespValue) -> Vec<&[u8]> {
    let RespValue::Map(entries) = reply else {
        panic!("HELLO must build a map: {reply:?}");
    };
    entries
        .iter()
        .map(|(k, _)| match k {
            RespValue::BulkString(Some(key)) => key.as_ref(),
            other => panic!("HELLO keys are bulk strings: {other:?}"),
        })
        .collect()
}

#[test]
fn hello_reply_has_valkeys_fields_in_order() {
    let state = make_state(TopologyManager::new(None, default_addr()).unwrap(), 0);
    let reply = build_hello_response(ProtocolVersion::Resp3, 42, &state);
    let expected: [&[u8]; 7] = [
        b"server", b"version", b"proto", b"id", b"mode", b"role", b"modules",
    ];
    assert_eq!(hello_keys(&reply), expected);

    let RespValue::Map(entries) = &reply else {
        unreachable!()
    };
    assert_eq!(entries[2].1, RespValue::Integer(3));
    assert_eq!(entries[3].1, RespValue::Integer(42));
    assert_eq!(entries[6].1, RespValue::array(vec![]));
}

#[test]
fn hello_reply_adds_availability_zone_when_configured() {
    let mut state = make_state(TopologyManager::new(None, default_addr()).unwrap(), 0);
    state.availability_zone = Some("us-east-1a".to_string());
    let reply = build_hello_response(ProtocolVersion::Resp2, 1, &state);
    let RespValue::Map(entries) = &reply else {
        panic!("HELLO must build a map: {reply:?}");
    };
    // Valkey 9.2 appends the zone after `modules`.
    assert_eq!(hello_keys(&reply).len(), 8);
    assert_eq!(
        entries[7],
        (
            RespValue::bulk(&b"availability_zone"[..]),
            RespValue::bulk(&b"us-east-1a"[..]),
        )
    );
}
