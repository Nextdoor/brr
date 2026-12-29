//! Regression test for the nightly-fuzz OOM findings.
//!
//! A malicious RESP frame can pack many `*<count>` / `%<count>` headers whose
//! declared counts are far larger than the elements actually present. If the
//! parser pre-allocates on the untrusted count it amplifies a few-KB input into
//! tens of MB of reserved-but-unused capacity. Sustained, that churn is what
//! exhausted RSS during fuzzing (the crashes were attributed to whatever input
//! happened to be running when the limit was crossed — including the empty
//! seed). This test feeds deliberately amplifying frames and asserts the
//! parser's allocation stays within a small multiple of the input size. It also
//! checks that `parse_command`, which reserves a slot per declared argument,
//! refuses a count the buffer cannot hold before reserving anything.
//!
//! Measuring allocation requires a custom global allocator, which is `unsafe`
//! by definition — the only place `unsafe` is permitted in this otherwise
//! safe-code crate, and confined to this test binary.
#![allow(unsafe_code)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use brr_protocol::parser::ParseError;
use brr_protocol::{parse_command, Parser};

/// Global allocator that tallies total bytes handed out. The counter is
/// monotonic (only `alloc`/`realloc` bump it), so it never underflows; for the
/// allocate-on-the-way-down, free-on-the-way-up parse below, total bytes
/// allocated tracks peak live memory closely.
struct Counting;

static ALLOCATED: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            ALLOCATED.fetch_add(layout.size(), Ordering::Relaxed);
        }
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// Build a nested aggregate bomb, inside-out, so every level declares the
/// largest element count its remaining buffer permits: `remaining / 3` for an
/// array (`*`), `remaining / 6` for a map (`%`), which just clears the parser's
/// guard. Parsing recurses to the bottom, reserving capacity at every level
/// simultaneously, before the invalid filler at the core forces an error and the
/// stack unwinds. Without a cap on pre-allocation, peak memory is quadratic in
/// the input size.
fn bomb(type_byte: char, min_element_len: usize, levels: usize, filler: usize) -> Vec<u8> {
    // Invalid trailing bytes: the innermost element parse fails immediately,
    // but only after every enclosing level has reserved its capacity.
    let mut buf = vec![b'a'; filler];
    for _ in 0..levels {
        let count = buf.len() / min_element_len;
        let mut next = format!("{type_byte}{count}\r\n").into_bytes();
        next.extend_from_slice(&buf);
        buf = next;
    }
    buf
}

fn bytes_allocated_parsing(input: &[u8], parse: fn(&[u8])) -> usize {
    // Run on a thread with a large stack so the parser recursion cannot
    // overflow the default 2 MiB test stack and mask the allocation.
    let input = input.to_vec();
    std::thread::Builder::new()
        .stack_size(64 * 1024 * 1024)
        .spawn(move || {
            ALLOCATED.store(0, Ordering::Relaxed);
            parse(&input);
            ALLOCATED.load(Ordering::Relaxed)
        })
        .unwrap()
        .join()
        .unwrap()
}

#[test]
fn parser_allocation_is_bounded_by_input() {
    // 100 levels stay under the parser's nesting limit, so it is the filler at
    // the core that fails, after every level has reserved.
    for (type_byte, min_element_len) in [('*', 3), ('%', 6)] {
        let input = bomb(type_byte, min_element_len, 100, 3072);
        let allocated = bytes_allocated_parsing(&input, |buf| {
            assert_eq!(
                Parser::parse(buf),
                Err(ParseError::Invalid("unknown type byte: 97".to_string()))
            );
        });
        eprintln!(
            "{type_byte}: input = {} bytes, allocated = {} bytes ({}x)",
            input.len(),
            allocated,
            allocated / input.len(),
        );

        // A handful-of-KB frame must stay within a small multiple of its own
        // size. A parser that trusts the counts overshoots by far.
        let ceiling = input.len() * 64;
        assert!(
            allocated <= ceiling,
            "{type_byte}: parser allocated {allocated} bytes for a {}-byte input (ceiling {ceiling})",
            input.len(),
        );
    }

    // `parse_command` reserves a slot per declared argument, so it must refuse
    // a count the buffer cannot hold (6 bytes per argument) before reserving
    // anything. Measured in this test, not its own: both share one counter.
    // The filler is complete empty arguments, one fewer than the smallest
    // count, so a parser that reserved only after reading some of them would
    // allocate too.
    let filler = 6000;
    for count in [filler / 6 + 1, filler, 1_000_000] {
        let mut input = format!("*{count}\r\n").into_bytes();
        input.extend(b"$0\r\n\r\n".repeat(filler / 6));
        let allocated = bytes_allocated_parsing(&input, |buf| {
            assert!(parse_command(buf).is_none());
        });
        assert_eq!(allocated, 0, "parse_command reserved for {count} arguments");
    }
}
