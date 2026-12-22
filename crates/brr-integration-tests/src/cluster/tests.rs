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
