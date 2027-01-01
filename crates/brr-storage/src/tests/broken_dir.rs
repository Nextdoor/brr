use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

/// A directory that can be opened but not read: `/proc/<pid>/net` of a child
/// that exited and was not waited for. The first read already fails, so what
/// becomes of entries read before an error is tested on `all_or_error`.
pub(crate) struct BrokenDir {
    child: Child,
    path: PathBuf,
}

impl BrokenDir {
    pub(crate) fn new() -> Self {
        let child = Command::new("true").spawn().unwrap();
        let proc_dir = PathBuf::from(format!("/proc/{}", child.id()));
        let path = proc_dir.join("net");
        let broken = Self { child, path };
        let deadline = Instant::now() + Duration::from_secs(10);
        while !std::fs::read_to_string(proc_dir.join("stat"))
            .unwrap()
            .contains(") Z ")
        {
            assert!(Instant::now() < deadline, "the child never ends");
            std::thread::sleep(Duration::from_millis(1));
        }
        let first = std::fs::read_dir(broken.path()).unwrap().next();
        assert!(matches!(first, Some(Err(_))), "{first:?}");
        broken
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for BrokenDir {
    fn drop(&mut self) {
        self.child.wait().unwrap();
    }
}
