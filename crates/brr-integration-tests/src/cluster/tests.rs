use super::*;

#[test]
fn pod_ip_requires_an_ip_and_the_pods_port() {
    assert_eq!(
        pod_ip("10.0.0.1:6379"),
        Some("10.0.0.1".parse::<IpAddr>().unwrap())
    );
    assert_eq!(
        pod_ip("fd00::1:6379"),
        Some("fd00::1".parse::<IpAddr>().unwrap())
    );
    for addr in [
        "10.0.0.1:6380",
        "10.0.0.1:0",
        "10.0.0.1",
        "pod.example:6379",
    ] {
        assert_eq!(pod_ip(addr), None, "{addr}");
    }
}

#[test]
fn check_process_id_accepts_only_the_expected_process() {
    let info = "# Server\r\nprocess_id:123\r\ntcp_port:6379\r\n";
    check_process_id(info, 123).unwrap();
    // Neither a different PID nor one sharing a prefix is ours.
    for other in [12, 1234, 456] {
        let err = check_process_id(info, other).unwrap_err().to_string();
        assert!(err.contains("process 123 answered"), "{err}");
    }
    let err = check_process_id("# Server\r\ntcp_port:123\r\n", 123).unwrap_err();
    assert!(err.to_string().contains("no process_id"), "{err}");
}
