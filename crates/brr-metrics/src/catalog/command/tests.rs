use super::*;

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
