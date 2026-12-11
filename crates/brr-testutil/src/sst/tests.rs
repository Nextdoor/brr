use super::*;
use tempfile::tempdir;

#[test]
fn test_create_sst_file() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("test.sst");

    let entries = vec![
        (b"key1".to_vec(), b"value1".to_vec()),
        (b"key2".to_vec(), b"value2".to_vec()),
        (b"key3".to_vec(), b"value3".to_vec()),
    ];

    let result = create_sst_file(&path, entries);
    assert!(result.is_ok());
    assert!(path.exists());
}

#[test]
fn test_sst_builder() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("builder.sst");

    let opts = Options::default();
    let mut builder = SstBuilder::new(&path, &opts).unwrap();
    builder.put(b"aaa", b"111").unwrap();
    builder.put(b"bbb", b"222").unwrap();
    builder.put(b"ccc", b"333").unwrap();
    let result_path = builder.finish().unwrap();

    assert!(result_path.exists());
}
