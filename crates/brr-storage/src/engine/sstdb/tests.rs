use super::super::tests::{open_snapshot, sst_group};

#[test]
#[cfg_attr(miri, ignore = "io_uring and RocksDB fixtures")]
fn a_retirement_notice_dropped_unsent_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    brr_testutil::uring::start(async {
        let snapshot = open_snapshot(vec![sst_group(&dir, "a", 1)]).await;
        let handle = snapshot.open_handle().await.unwrap();
        let group = handle.groups[0].as_ref().unwrap();
        let retired = group.when_retired();
        group.retired.0.borrow_mut().clear();
        let error = retired.await.unwrap_err().to_string();
        assert!(error.contains("acknowledgement dropped"), "{error}");
    });
}
