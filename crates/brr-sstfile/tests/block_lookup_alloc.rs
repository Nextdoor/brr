//! Count only allocations made by the lookup on this test thread. Fixture
//! construction, assertions, and the test harness are outside measurement.
//! The unsafe allocator adapter is confined to this integration-test binary.
#![allow(unsafe_code)]

#[path = "support/block_lookup.rs"]
mod fixture;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::hint::black_box;

use brr_sstfile::{Block, EntrySizeLimits, GetResult};

struct Counting;

thread_local! {
    // (allocation/reallocation calls, requested bytes), enabled only for lookup.
    static ALLOCATIONS: Cell<Option<(usize, usize)>> = const { Cell::new(None) };
}

fn record(bytes: usize) {
    let _ = ALLOCATIONS.try_with(|counter| {
        if let Some((calls, total)) = counter.get() {
            counter.set(Some((calls + 1, total + bytes)));
        }
    });
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            record(layout.size());
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let ptr = unsafe { System.realloc(ptr, layout, size) };
        if !ptr.is_null() {
            record(size);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn lookup(block: &Block, key: &[u8]) -> (GetResult, (usize, usize)) {
    ALLOCATIONS.with(|counter| counter.set(Some((0, 0))));
    let result = black_box(block).get_with_context(black_box(key), &EntrySizeLimits::default());
    let allocations = ALLOCATIONS.with(|counter| counter.take().unwrap());
    (result.unwrap(), allocations)
}

#[test]
fn restart_hit_allocates_only_the_returned_value() {
    let block = fixture::block(&[b"aa", b"ab", b"ac", b"ad"], 2, 1);
    for key in [b"aa", b"ac"] {
        let (result, allocations) = lookup(&block, key);
        assert!(matches!(result, GetResult::Found(value) if value.as_ref() == fixture::VALUE));
        assert_eq!(allocations, (1, fixture::VALUE.len()));
    }
}

#[test]
fn restart_tombstone_and_early_miss_do_not_allocate() {
    let block = fixture::block(&[b"aa", b"ab"], 2, 0);
    let (result, allocations) = lookup(&block, b"aa");
    assert!(matches!(result, GetResult::Tombstone));
    assert_eq!(allocations, (0, 0));

    let (result, allocations) = lookup(&block, b"a");
    assert!(matches!(result, GetResult::NotFound));
    assert_eq!(allocations, (0, 0));
}

#[test]
fn reconstruction_keeps_one_scratch_allocation_for_growing_small_keys() {
    // An exact-sized first allocation would reallocate as each key grows.
    let block = fixture::block(&[b"a", b"ab", b"abc", b"abcd"], 4, 1);
    let (result, allocations) = lookup(&block, b"abcd");
    assert!(matches!(result, GetResult::Found(value) if value.as_ref() == fixture::VALUE));
    assert_eq!(allocations, (2, 64 + fixture::VALUE.len()));

    let (result, allocations) = lookup(&block, b"abcde");
    assert!(matches!(result, GetResult::NotFound));
    assert_eq!(allocations, (1, 64));
}
