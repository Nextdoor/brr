use super::*;

/// Look for Docker with these variables set and only `socket` present.
fn present(env: &[(&str, &str)], socket: &str) -> bool {
    is_present(
        |name| {
            let (_, value) = env.iter().find(|(var, _)| *var == name)?;
            Some(value.into())
        },
        |path| path.to_str() == Some(socket),
    )
}

#[test]
fn docker_is_present_with_a_host_or_a_known_socket() {
    let dirs = [("HOME", "/home/me"), ("XDG_RUNTIME_DIR", "/run/me")];
    assert!(!present(&[], ""));
    assert!(!present(&dirs, ""));
    assert!(!present(&dirs, "/elsewhere/docker.sock"));
    assert!(present(&[("DOCKER_HOST", "tcp://docker:2375")], ""));
    assert!(present(&[], "/var/run/docker.sock"));
    for socket in [
        "/run/me/.docker/run/docker.sock",
        "/home/me/.docker/run/docker.sock",
        "/home/me/.docker/desktop/docker.sock",
    ] {
        assert!(present(&dirs, socket), "{socket}");
        assert!(!present(&[], socket), "{socket} without its directory set");
    }
}
