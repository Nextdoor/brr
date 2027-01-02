use std::time::Duration;

use super::*;
use crate::testutil::{capture, counter, family, series};

/// The registry hands out dense, stable slots per name, and reports the
/// pool exhausted (rather than panicking or recycling) past MAX_KEYSPACES.
/// Uses its own `CommandShared` so it can fill the pool without starving
/// the process-global registry other tests register into.
#[test]
#[cfg_attr(
    miri,
    ignore = "registers all 65,536 slots; too slow to interpret, and safe code"
)]
fn slot_registry_is_stable_and_reports_exhaustion() {
    assert_eq!(MAX_KEYSPACES, 65_536, "the limit the spec documents");
    let shared = CommandShared::default();
    let handles = AccessCountHandles::resolve("registry-test");

    let first = shared.register("ks-0", &handles).expect("pool is empty");
    assert_eq!(
        shared.register("ks-0", &handles).expect("known name").idx(),
        first.idx(),
        "re-registering a name returns its existing slot"
    );
    for i in 1..MAX_KEYSPACES {
        assert!(shared.register(&format!("ks-{i}"), &handles).is_some());
    }
    assert!(
        shared.register("one-too-many", &handles).is_none(),
        "a full pool reports None; that keyspace goes uncounted"
    );
    assert_eq!(
        shared.register("ks-0", &handles).expect("known name").idx(),
        first.idx(),
        "known names still resolve after the pool fills"
    );
}

/// Each command kind publishes its own family.
#[test]
fn durations_are_published_by_command_kind() {
    let kinds = [
        (CmdKind::Get, "get"),
        (CmdKind::MGet, "mget"),
        (CmdKind::Exists, "exists"),
        (CmdKind::Scan, "scan"),
        (CmdKind::Ping, "ping"),
        (CmdKind::Echo, "echo"),
        (CmdKind::Cluster, "cluster"),
        (CmdKind::Info, "info"),
        (CmdKind::Other, "other"),
    ];
    assert_eq!(kinds.len(), CmdKind::COUNT);
    // A power of two apart, so no two kinds share a bucket.
    let seconds = |i: usize| f64::from(1u32 << i);
    let published = capture(|| {
        let shared = CommandShared::default();
        for (i, (kind, _)) in kinds.into_iter().enumerate() {
            record_duration(kind, seconds(i));
        }
        DataPlaneAggregator::with(|a| a.command.merge_into(&shared));
        shared.emit();
    });
    let expected = kinds.iter().enumerate().flat_map(|(i, (_, label))| {
        family(
            "command.duration_seconds",
            &format!("cmd={label}"),
            seconds(i),
        )
    });
    assert_eq!(published, series(expected));
}

/// The timer records the time between its creation and its drop, under its own
/// kind. A mock clock makes the duration exact, and under Miri avoids quanta's
/// TSC calibration, which uses inline assembly.
#[test]
fn cmd_timer_records_the_elapsed_time_on_drop() {
    let published = capture(|| {
        let shared = CommandShared::default();
        let (clock, mock) = quanta::Clock::mock();
        quanta::with_clock(&clock, || {
            mock.increment(Duration::from_secs(1));
            let timer = CmdTimer::new(CmdKind::Ping);
            mock.increment(Duration::from_micros(5));
            drop(timer);
            mock.increment(Duration::from_secs(1));
        });
        DataPlaneAggregator::with(|a| a.command.merge_into(&shared));
        shared.emit();
    });
    let expected = CmdKind::LABELS.iter().flat_map(|&label| {
        let seconds = if label == "ping" { 5.0e-6 } else { 0.0 };
        family("command.duration_seconds", &format!("cmd={label}"), seconds)
    });
    assert_eq!(published, series(expected));
}

fn counts(row: &AccessRow) -> [u64; 6] {
    [row.get, row.mget, row.exists, row.scan, row.hit, row.miss]
}

fn row([get, mget, exists, scan, hit, miss]: [u64; 6]) -> AccessRow {
    AccessRow {
        get,
        mget,
        exists,
        scan,
        hit,
        miss,
    }
}

/// Each `record_*` adds to its own column of its own keyspace's row.
#[test]
fn keyspace_records_go_to_their_own_column_and_row() {
    let first = KeyspaceAccessMetrics::new("columns-first");
    let second = KeyspaceAccessMetrics::new("columns-second");
    let slots = [&first, &second].map(|ks| ks.slot_index().expect("the registry has room"));
    // What a drain does, without touching the shared mirror other tests read.
    DataPlaneAggregator::with(|a| {
        let rows = slots[0].max(slots[1]) + 1;
        a.command.access.resize(rows, AccessRow::EMPTY);
    });

    first.record_get();
    for _ in 0..2 {
        first.record_mget();
    }
    for _ in 0..3 {
        first.record_exists();
    }
    for _ in 0..4 {
        first.record_scan();
    }
    first.record_key_reads(5, 0);
    first.record_key_reads(0, 6);
    first.record_key_reads(0, 0);
    second.record_key_reads(10, 20);
    // A keyspace that got no slot is uncounted, not misattributed.
    let unslotted = KeyspaceAccessMetrics { slot: None };
    unslotted.record_get();

    DataPlaneAggregator::with(|a| {
        let mut rows: Vec<_> = a.command.access.iter().map(counts).collect();
        assert_eq!(std::mem::take(&mut rows[slots[0]]), [1, 2, 3, 4, 5, 6]);
        assert_eq!(std::mem::take(&mut rows[slots[1]]), [0, 0, 0, 0, 10, 20]);
        assert_eq!(rows.concat().iter().sum::<u64>(), 0, "no other row moved");
    });
}

/// Rows from two workers add up per keyspace and are published once, each
/// column through its own counter.
#[test]
fn keyspace_counts_add_across_workers_and_are_published_once() {
    let published = capture(|| {
        let shared = CommandShared::default();
        for name in ["a", "b"] {
            let handles = AccessCountHandles::resolve(name);
            shared.register(name, &handles).expect("pool is empty");
        }
        // The second worker saw only the first keyspace so far.
        for rows in [
            vec![row([1, 2, 3, 4, 5, 6]), row([0, 0, 0, 0, 0, 9])],
            vec![row([10, 20, 30, 40, 50, 60])],
        ] {
            let mut worker = Box::new(CommandLocal::EMPTY);
            worker.access = rows;
            worker.merge_into(&shared);
            assert_eq!(worker.access.len(), 2, "the drain picks up every slot");
            worker.merge_into(&shared);
        }
        shared.emit();
        shared.emit();
    });

    let mut expected = Vec::new();
    for (ks, [get, mget, exists, scan, hit, miss]) in
        [("a", [11, 22, 33, 44, 55, 66]), ("b", [0, 0, 0, 0, 0, 9])]
    {
        for (cmd, count) in [
            ("get", get),
            ("mget", mget),
            ("exists", exists),
            ("scan", scan),
        ] {
            let name = format!("command.count{{cmd={cmd},keyspace={ks}}}");
            expected.push((name, counter(count)));
        }
        for (result, count) in [("hit", hit), ("miss", miss)] {
            let name = format!("keyspace.key.read{{keyspace={ks},result={result}}}");
            expected.push((name, counter(count)));
        }
    }
    for label in CmdKind::LABELS {
        expected.extend(family(
            "command.duration_seconds",
            &format!("cmd={label}"),
            0.0,
        ));
    }
    assert_eq!(published, series(expected));
}

/// A row is merged whichever of its columns are set: each alone, and each pair
/// holding equal counts. Every combination is a keyspace of its own.
#[test]
fn a_row_with_any_column_set_is_merged() {
    let combinations: Vec<[u64; 6]> = (0..6)
        .flat_map(|i| (i..6).map(move |j| std::array::from_fn(|c| u64::from(c == i || c == j))))
        .collect();
    let shared = CommandShared::default();
    let handles = AccessCountHandles::resolve("sparse");
    let mut worker = Box::new(CommandLocal::EMPTY);
    for (i, &counts) in combinations.iter().enumerate() {
        let slot = shared.register(&format!("sparse-{i}"), &handles);
        assert_eq!(slot.expect("the pool has room").idx(), i);
        worker.access.push(row(counts));
    }
    worker.merge_into(&shared);

    let slots = shared.access_slots.read().unwrap();
    let merged: Vec<_> = slots
        .iter()
        .map(|slot| {
            let row = &slot.row;
            [
                &row.get,
                &row.mget,
                &row.exists,
                &row.scan,
                &row.hit,
                &row.miss,
            ]
            .map(|count| count.load(Ordering::Relaxed))
        })
        .collect();
    assert_eq!(merged, combinations);
}

/// Threads that register the same new names at once agree on every slot, and
/// each name takes one slot.
#[test]
fn concurrent_registration_assigns_one_slot_per_name() {
    const THREADS: usize = 4;
    let names = if cfg!(miri) { 10 } else { 500 };
    let shared = CommandShared::default();
    let handles = AccessCountHandles::resolve("concurrent");
    let barrier = std::sync::Barrier::new(THREADS);
    let assigned: Vec<Vec<Option<usize>>> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..THREADS)
            .map(|_| {
                scope.spawn(|| {
                    (0..names)
                        .map(|i| {
                            barrier.wait();
                            // No unwrap: a panic here would leave the other
                            // threads waiting at the barrier.
                            shared
                                .register(&format!("ks-{i}"), &handles)
                                .map(KeyspaceSlot::idx)
                        })
                        .collect()
                })
            })
            .collect();
        threads.into_iter().map(|t| t.join().unwrap()).collect()
    });
    let in_order: Vec<_> = (0..names).map(Some).collect();
    assert_eq!(assigned, vec![in_order; THREADS]);
    assert_eq!(shared.access_slots.read().unwrap().len(), names);
}
