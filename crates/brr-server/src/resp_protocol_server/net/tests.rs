use super::*;

#[test]
fn accept_with_phase_recheck_cancels_and_reaps_pending_accept() {
    brr_testutil::uring::start_compio(async {
        let listener =
            compio::net::TcpListener::bind("127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap())
                .await
                .unwrap();

        // No client connects, so the in-flight `accept` SQE never completes on
        // its own. The backstop interval must fire, drop the accept (compio
        // cancels it on drop), and surface `Recheck` so the caller can re-read
        // the phase. The outer timeout guards against the accept hanging forever.
        let event = compio::time::timeout(
            Duration::from_secs(2),
            accept_with_phase_recheck(&listener, Duration::from_millis(20), 0),
        )
        .await
        .expect("accept backstop should fire within 2s")
        .expect("backstop should not surface as accept failure");
        assert!(matches!(event, AcceptLoopEvent::Recheck));
    });
}

#[test]
fn accept_with_phase_recheck_returns_a_ready_connection() {
    brr_testutil::uring::start_compio(async {
        let listener =
            compio::net::TcpListener::bind("127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap())
                .await
                .unwrap();
        let addr = listener.local_addr().unwrap();

        let client_task = compio::runtime::spawn(async move {
            let _ = compio::net::TcpStream::connect(addr).await;
        });

        // A connection is pending, so accept must win over the (generous)
        // backstop and return `Accepted` rather than re-checking.
        let event = compio::time::timeout(
            Duration::from_secs(2),
            accept_with_phase_recheck(&listener, Duration::from_secs(5), 0),
        )
        .await
        .expect("accept should observe the connection within 2s")
        .expect("accept of a real connection should not error");
        assert!(matches!(event, AcceptLoopEvent::Accepted(_, _)));

        let _ = client_task.await;
    });
}

// ---- accept-time placement ----------------------------------------------

fn counts(values: &[usize]) -> Arc<[AtomicUsize]> {
    values.iter().map(|&v| AtomicUsize::new(v)).collect()
}

fn snapshot(counts: &[AtomicUsize]) -> Vec<usize> {
    counts.iter().map(|c| c.load(Ordering::SeqCst)).collect()
}

#[test]
fn least_loaded_keeps_ties_on_the_accepting_thread() {
    let c = counts(&[2, 2, 2]);
    assert_eq!(balancer::least_loaded(&c, 1), (1, 2));
    // A strictly lower count elsewhere wins even when others tie with us.
    let c = counts(&[3, 1, 3]);
    assert_eq!(balancer::least_loaded(&c, 2), (1, 1));
    // Tie between us and another thread at the minimum: stay local.
    let c = counts(&[3, 1, 1]);
    assert_eq!(balancer::least_loaded(&c, 2), (2, 1));
    // Several strictly lower threads: the lowest count wins, first index on ties.
    let c = counts(&[5, 2, 1, 1]);
    assert_eq!(balancer::least_loaded(&c, 0), (2, 1));
}

#[test]
fn balancer_claims_and_releases_per_thread_slots() {
    let c = counts(&[0, 0, 0]);
    let (balancer, _receivers) = AcceptBalancer::new(Arc::clone(&c), true);

    let slot_a = balancer.claim(1);
    let slot_b = balancer.claim(1);
    let slot_c = balancer.claim(2);
    assert_eq!(snapshot(&c), vec![0, 2, 1]);
    assert_eq!(slot_a.thread(), 1);

    // Thread 1 accepting now: thread 0 is strictly emptier, so reserve it.
    let placement_a = balancer.claim_target(1);
    assert_eq!(placement_a.thread(), 0);
    // Thread 0 accepting: it is tied at the minimum, so reserve locally.
    let placement_b = balancer.claim_target(0);
    assert_eq!(placement_b.thread(), 0);

    drop(slot_a);
    drop(slot_b);
    drop(slot_c);
    drop(placement_a);
    drop(placement_b);
    assert_eq!(snapshot(&c), vec![0, 0, 0]);
}

#[test]
fn concurrent_acceptors_do_not_stampede_one_stale_minimum() {
    use std::sync::Barrier;

    const THREADS: usize = 4;
    const CLAIMS: usize = 32;

    let c = counts(&[0; THREADS]);
    let (balancer, _receivers) = AcceptBalancer::new(Arc::clone(&c), true);
    let balancer = Arc::new(balancer);
    let barrier = Arc::new(Barrier::new(CLAIMS));

    let workers: Vec<_> = (0..CLAIMS)
        .map(|_| {
            let balancer = Arc::clone(&balancer);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                // Make every acceptor prefer the same local thread on its first
                // balanced observation. Only one may reserve that observation;
                // the rest must retry against the updated counts.
                balancer.claim_target(3)
            })
        })
        .collect();

    let slots: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();
    assert_eq!(snapshot(&c), vec![CLAIMS / THREADS; THREADS]);

    drop(slots);
    assert_eq!(snapshot(&c), vec![0; THREADS]);
}

#[test]
fn balancer_disabled_always_keeps_connections_local() {
    let c = counts(&[9, 0, 0]);
    let (balancer, _receivers) = AcceptBalancer::new(Arc::clone(&c), false);
    // Counters are still maintained so the spread stays observable.
    let slot = balancer.claim_target(0);
    assert_eq!(slot.thread(), 0);
    assert_eq!(snapshot(&c), vec![10, 0, 0]);
    drop(slot);
    assert_eq!(snapshot(&c), vec![9, 0, 0]);
}

#[test]
fn hand_off_to_a_gone_thread_returns_the_message_with_slots_intact() {
    let c = counts(&[0, 0]);
    let (balancer, mut receivers) = AcceptBalancer::new(Arc::clone(&c), true);
    // Thread 1 has exited: its receiver is gone.
    drop(receivers.remove(1));

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (accepted, peer_addr) = listener.accept().unwrap();

    let pod = Arc::new(AtomicUsize::new(1));
    let handoff = Handoff {
        stream: accepted,
        peer_addr,
        pod_slot: ActiveConnectionGuard(Arc::clone(&pod)),
        thread_slot: balancer.claim(1),
    };
    assert_eq!(snapshot(&c), vec![0, 1]);

    let returned = balancer
        .hand_off(1, handoff)
        .expect_err("handoff to a thread without a receiver must fail");
    // Nothing released yet: the acceptor still owns the connection and slots.
    assert_eq!(snapshot(&c), vec![0, 1]);
    assert_eq!(pod.load(Ordering::SeqCst), 1);

    // Dropping the returned message releases both slots and closes the socket.
    drop(returned);
    assert_eq!(snapshot(&c), vec![0, 0]);
    assert_eq!(pod.load(Ordering::SeqCst), 0);
    drop(client);
}

#[test]
fn hand_off_delivers_to_a_live_thread() {
    let c = counts(&[0, 0]);
    let (balancer, mut receivers) = AcceptBalancer::new(Arc::clone(&c), true);
    let mut rx = receivers.remove(1);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (accepted, peer_addr) = listener.accept().unwrap();
    let pod = Arc::new(AtomicUsize::new(1));

    let sent = balancer.hand_off(
        1,
        Handoff {
            stream: accepted,
            peer_addr,
            pod_slot: ActiveConnectionGuard(Arc::clone(&pod)),
            thread_slot: balancer.claim(1),
        },
    );
    assert!(sent.is_ok(), "receiver is alive, handoff must be accepted");

    let delivered = rx.try_recv().expect("message should be queued");
    assert_eq!(delivered.peer_addr, peer_addr);
    assert_eq!(delivered.thread_slot.thread(), 1);
    assert_eq!(snapshot(&c), vec![0, 1]);
}
