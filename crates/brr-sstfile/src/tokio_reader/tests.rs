use super::*;
use crate::block_reader::BlockReader;
use std::io::ErrorKind;
use tempfile::tempdir;

#[tokio::test]
async fn test_open_with_id_preserves_requested_file_id_and_size() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("reader.bin");
    std::fs::write(&path, b"abcdef").unwrap();

    let reader = TokioBlockReader::open_with_id(&path, 123).await.unwrap();
    assert_eq!(reader.file_id(), 123);
    assert_eq!(reader.file_size(), 6);
}

#[tokio::test]
async fn test_read_exact_at_returns_requested_slice() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("reader.bin");
    std::fs::write(&path, b"abcdefgh").unwrap();

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let bytes = reader.read_exact_at(2, 3).await.unwrap();
    assert_eq!(&bytes[..], b"cde");
}

#[tokio::test]
async fn test_read_exact_at_is_independent_across_calls() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("reader.bin");
    std::fs::write(&path, b"abcdefgh").unwrap();

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let first = reader.read_exact_at(5, 2).await.unwrap();
    let second = reader.read_exact_at(0, 4).await.unwrap();

    assert_eq!(&first[..], b"fg");
    assert_eq!(&second[..], b"abcd");
}

#[tokio::test]
async fn test_read_exact_at_past_end_reports_unexpected_eof() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("reader.bin");
    std::fs::write(&path, b"abcd").unwrap();

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = reader.read_exact_at(3, 2).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::UnexpectedEof);
}
