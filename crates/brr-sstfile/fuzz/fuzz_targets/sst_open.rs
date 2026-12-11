//! Fuzz target for whole-file SST open and metadata parsing.
//!
//! Feeds arbitrary file bytes to `SstReader::open`, then exercises a few
//! metadata-only paths on successfully opened files. This covers footer,
//! metaindex, properties, bloom, and index loading together.
//!
//! Input is raw bytes (not an `Arbitrary` struct) so a real `.sst` file dropped
//! into the corpus maps directly onto the input — essential here, since `open`
//! rejects anything without the exact 8-byte table magic number in the footer
//! and would otherwise be unreachable from random bytes.

#![no_main]

use std::future::Future;
use std::io;
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

use brr_sstfile::{try_read_resident_block, BlockReader, SstReader};
use bytes::Bytes;
use libfuzzer_sys::fuzz_target;

struct MemBlockReader {
    data: Vec<u8>,
    file_id: u64,
}

impl BlockReader for MemBlockReader {
    async fn read_exact_at(&self, offset: u64, len: usize) -> io::Result<Bytes> {
        let start = offset as usize;
        let end = start.saturating_add(len);
        if end > self.data.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "read past end",
            ));
        }
        Ok(Bytes::copy_from_slice(&self.data[start..end]))
    }

    fn file_size(&self) -> u64 {
        self.data.len() as u64
    }

    fn file_id(&self) -> u64 {
        self.file_id
    }

    // Everything is memory-resident by definition, so the borrowed fast path
    // (`try_read_resident_block`) is always available — this is what lets the
    // harness exercise it at all.
    fn resident_slice(&self, offset: u64, len: usize) -> Option<&[u8]> {
        let start = usize::try_from(offset).ok()?;
        let end = start.checked_add(len)?;
        self.data.get(start..end)
    }
}

fn noop_waker() -> Waker {
    unsafe fn clone(_: *const ()) -> RawWaker {
        RawWaker::new(std::ptr::null(), &VTABLE)
    }
    unsafe fn wake(_: *const ()) {}
    unsafe fn wake_by_ref(_: *const ()) {}
    unsafe fn drop(_: *const ()) {}

    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop);
    let raw = RawWaker::new(std::ptr::null(), &VTABLE);
    // SAFETY: the vtable never touches the null data pointer.
    unsafe { Waker::from_raw(raw) }
}

fn block_on_ready<F: Future>(future: F) -> F::Output {
    let waker = noop_waker();
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    match future.as_mut().poll(&mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("MemBlockReader futures must not yield"),
    }
}

fuzz_target!(|data: &[u8]| {
    let reader = MemBlockReader {
        data: data.to_vec(),
        file_id: 0,
    };

    let mut sst = match block_on_ready(SstReader::open(reader)) {
        Ok(sst) => sst,
        Err(_) => return,
    };

    let _ = sst.footer();
    let _ = sst.key_range();
    let _ = sst.has_tombstones();
    // Re-walks the metaindex and reads every filter block (full or one per
    // partition) — the tooling-only re-extraction path that `open` does not
    // exercise.
    let _ = block_on_ready(sst.read_filter_blocks());
    let _ = sst.take_bloom_filter();
    let _ = sst.take_prepared_dict();
    if let Ok(entries) = sst.take_data_block_entries() {
        // The borrowed page-cache read path over a real data-block handle:
        // trailer decode + checksum verification on the resident slice.
        if let Some(&(_, handle)) = entries.first() {
            let _ = try_read_resident_block(sst.reader(), sst.footer(), handle, true);
        }
    }
});
