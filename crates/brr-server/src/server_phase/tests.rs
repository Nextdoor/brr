use super::*;

#[test]
fn server_phase_roundtrip() {
    for phase in [
        ServerPhase::Starting,
        ServerPhase::Serving,
        ServerPhase::Propagating,
        ServerPhase::Draining,
        ServerPhase::ForceClose,
        ServerPhase::Done,
    ] {
        assert_eq!(ServerPhase::from_u8(phase as u8), phase);
    }
}

#[test]
fn invalid_server_phase_logs_and_defaults_to_starting() {
    assert_eq!(ServerPhase::from_u8(u8::MAX), ServerPhase::Starting);
}

#[test]
fn phase_ordering_is_monotonic_lifecycle_contract() {
    assert!(ServerPhase::Serving < ServerPhase::Propagating);
    assert!(ServerPhase::Propagating < ServerPhase::Draining);
    assert!(ServerPhase::Draining < ServerPhase::ForceClose);
    assert!(ServerPhase::ForceClose < ServerPhase::Done);

    assert!(ServerPhase::ForceClose.stops_accepting_connections());
    assert!(ServerPhase::ForceClose.withdraws_local_routing());
    assert!(ServerPhase::Done.force_closes_connections());
    assert!(!ServerPhase::Propagating.stops_accepting_connections());
    assert!(!ServerPhase::Serving.withdraws_local_advertisement());
    assert!(ServerPhase::Propagating.withdraws_local_advertisement());
    assert!(!ServerPhase::Propagating.withdraws_local_routing());
}

#[tokio::test]
async fn phase_cell_set_wakes_subscribers() {
    let cell = PhaseCell::new(ServerPhase::Serving);
    let mut rx = cell.subscribe();

    cell.set(ServerPhase::Propagating);
    rx.changed().await.unwrap();
    assert_eq!(*rx.borrow(), ServerPhase::Propagating);
}

#[tokio::test]
async fn wait_until_phase_returns_immediately_when_already_past() {
    let cell = PhaseCell::new(ServerPhase::Draining);
    let mut rx = cell.subscribe();
    // Already at Draining — should not block.
    wait_until_phase(&cell, &mut rx, ServerPhase::Draining).await;
}

#[tokio::test]
async fn wait_until_phase_blocks_until_target() {
    let cell = std::sync::Arc::new(PhaseCell::new(ServerPhase::Serving));
    let mut rx = cell.subscribe();
    let cell2 = std::sync::Arc::clone(&cell);

    let waiter = tokio::spawn(async move {
        wait_until_phase(&cell2, &mut rx, ServerPhase::Draining).await;
        cell2.get()
    });

    // Propagating is below the target — must not wake the waiter.
    cell.set(ServerPhase::Propagating);
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert!(!waiter.is_finished());

    cell.set(ServerPhase::Draining);
    let observed = waiter.await.unwrap();
    assert!(observed.has_reached(ServerPhase::Draining));
}
