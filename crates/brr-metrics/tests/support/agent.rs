//! A stand-in Datadog agent: a loopback UDP socket that collects what the
//! DogStatsD exporter sends.

use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::net::UdpSocket;
use std::time::{Duration, Instant};

/// Well past the exporter's 3-second flush interval, so only a metric that is
/// never sent reaches it.
const DEADLINE: Duration = Duration::from_secs(30);

pub struct Agent {
    socket: UdpSocket,
}

impl Agent {
    pub fn start() -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0").expect("bind a loopback UDP socket");
        socket
            .set_read_timeout(Some(Duration::from_millis(100)))
            .expect("set the read timeout");
        Self { socket }
    }

    pub fn address(&self) -> String {
        self.socket.local_addr().expect("local address").to_string()
    }

    /// Collect messages until each of `wanted` has arrived verbatim, and return
    /// everything received. Panics with what did arrive at the deadline.
    pub fn receive_all(&self, wanted: &[&str]) -> BTreeSet<String> {
        let start = Instant::now();
        let mut received = BTreeSet::new();
        let mut packet = [0; 65_536];
        while !wanted.iter().all(|line| received.contains(*line)) {
            assert!(
                start.elapsed() < DEADLINE,
                "wanted {wanted:#?}, received {received:#?}"
            );
            let len = match self.socket.recv(&mut packet) {
                Ok(len) => len,
                // The read timeout, reported as either kind by platform.
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                    continue;
                }
                Err(e) => panic!("receive from the exporter: {e}"),
            };
            let text = std::str::from_utf8(&packet[..len]).expect("DogStatsD is text");
            received.extend(text.lines().map(str::to_string));
        }
        received
    }
}
