use super::*;

#[test]
fn test_no_compression() {
    let data = b"hello world";
    let result = decompress(data, CompressionType::None, None).unwrap();
    assert_eq!(result, data);
}

#[test]
#[cfg_attr(miri, ignore = "exercises the zstd C library")]
fn test_prepared_dict_exposes_raw_bytes_and_len() {
    let prepared = PreparedDict::new(b"dictionary-bytes");
    assert_eq!(prepared.raw_len(), b"dictionary-bytes".len());
    assert_eq!(prepared.raw_bytes(), b"dictionary-bytes");
    let _ = prepared.decoder_dict();
}

#[test]
#[cfg_attr(miri, ignore = "exercises the zstd C library")]
fn test_prepared_dict_defers_zstd_ddict_until_first_use() {
    let prepared = PreparedDict::new(b"dictionary-bytes");
    // raw_bytes / raw_len must not force Zstd DDict construction —
    // LZ4-only callers should pay zero for the pre-digested dictionary.
    assert_eq!(prepared.raw_bytes(), b"dictionary-bytes");
    assert_eq!(prepared.raw_len(), b"dictionary-bytes".len());
    assert!(
        prepared.decoder_dict.get().is_none(),
        "DecoderDictionary should not be built until decoder_dict() is called"
    );
    let _ = prepared.decoder_dict();
    assert!(
        prepared.decoder_dict.get().is_some(),
        "DecoderDictionary should be cached after first decoder_dict() call"
    );
}

#[test]
fn test_decompress_context_lz4_does_not_allocate_zstd_or_snap() {
    // LZ4 (with and without dict) is the production codec; we must not
    // pay for the ~150 KB Zstd workspace or Snappy decoder.
    let original = b"hello world, lz4 lazy-init test";
    let compressed = lz4_flex::compress(original);
    let mut rocksdb_format = Vec::new();
    encode_varint32(&mut rocksdb_format, original.len() as u32);
    rocksdb_format.extend_from_slice(&compressed);

    let mut ctx = DecompressContext::new().unwrap();
    assert!(ctx.zstd.is_none() && ctx.snap.is_none());

    let _ = ctx
        .decompress(&rocksdb_format, CompressionType::Lz4, None)
        .unwrap();
    assert!(
        ctx.zstd.is_none(),
        "Zstd Decompressor must not be allocated for LZ4 paths"
    );
    assert!(
        ctx.snap.is_none(),
        "Snappy Decoder must not be allocated for LZ4 paths"
    );

    // LZ4-with-dict must not touch the Zstd `DecoderDictionary` either.
    let dict = b"shared prefix bytes used as lz4 dictionary";
    let dict_compressed = lz4_flex::block::compress_with_dict(original, dict);
    let mut dict_rocksdb_format = Vec::new();
    encode_varint32(&mut dict_rocksdb_format, original.len() as u32);
    dict_rocksdb_format.extend_from_slice(&dict_compressed);

    let prepared = PreparedDict::new(dict);
    let _ = ctx
        .decompress(&dict_rocksdb_format, CompressionType::Lz4, Some(&prepared))
        .unwrap();
    assert!(ctx.zstd.is_none());
    assert!(ctx.snap.is_none());
    assert!(
        prepared.decoder_dict.get().is_none(),
        "LZ4+dict must not trigger Zstd DecoderDictionary construction"
    );
}

#[test]
#[cfg_attr(miri, ignore = "exercises the zstd C library")]
fn test_decompress_context_allocates_zstd_on_first_zstd_call() {
    let original = b"zstd lazy-init test data";
    let compressed = zstd::encode_all(&original[..], 3).unwrap();
    let mut rocksdb_format = Vec::new();
    encode_varint32(&mut rocksdb_format, original.len() as u32);
    rocksdb_format.extend_from_slice(&compressed);

    let mut ctx = DecompressContext::new().unwrap();
    assert!(ctx.zstd.is_none());

    let _ = ctx
        .decompress(&rocksdb_format, CompressionType::Zstd, None)
        .unwrap();
    assert!(
        ctx.zstd.is_some(),
        "Zstd Decompressor must be allocated after first Zstd call"
    );
    assert!(
        ctx.snap.is_none(),
        "Snappy Decoder must remain unallocated for Zstd-only callers"
    );
}

/// Encode a varint32 the same way RocksDB does.
fn encode_varint32(buf: &mut Vec<u8>, mut val: u32) {
    loop {
        if val < 0x80 {
            buf.push(val as u8);
            return;
        }
        buf.push((val as u8) | 0x80);
        val >>= 7;
    }
}

#[test]
#[cfg_attr(miri, ignore = "exercises the zstd C library")]
fn test_zstd_roundtrip() {
    let original = b"hello world, this is test data for zstd compression";
    let compressed = zstd::encode_all(&original[..], 3).unwrap();
    // Prepend RocksDB-style varint32 decompressed size
    let mut rocksdb_format = Vec::new();
    encode_varint32(&mut rocksdb_format, original.len() as u32);
    rocksdb_format.extend_from_slice(&compressed);
    let decompressed = decompress(&rocksdb_format, CompressionType::Zstd, None).unwrap();
    assert_eq!(decompressed, original);
}

#[test]
#[cfg_attr(miri, ignore = "exercises the zstd C library")]
fn test_zstd_invalid_data() {
    // Even with a valid size prefix, invalid zstd data should error
    let mut bad_data = Vec::new();
    encode_varint32(&mut bad_data, 100);
    bad_data.extend_from_slice(b"not valid zstd");
    assert!(decompress(&bad_data, CompressionType::Zstd, None).is_err());
}

#[test]
#[cfg_attr(miri, ignore = "exercises the zstd C library")]
fn test_corrupt_zstd_dict_errors_instead_of_panicking() {
    // A buffer carrying the zstd dictionary magic (0xEC30A437, LE) with a
    // corrupt body makes ZSTD_createDDict return null; DecoderDictionary::copy
    // would turn that into a panic. Since the dictionary comes from an
    // untrusted SST, decoder_dict() must report a clean error instead.
    // (Regression: sst_open fuzz crash-2d6e0b0b.)
    let mut corrupt = vec![0x37, 0xa4, 0x30, 0xec];
    corrupt.extend_from_slice(&[0xff; 64]);
    let prepared = PreparedDict::new(&corrupt);
    assert!(
        prepared.decoder_dict().is_err(),
        "corrupt formatted zstd dict must error, not panic"
    );

    // And the error must surface through a real Zstd-with-dict decompression
    // rather than aborting the process.
    let original = b"payload compressed with a real dict";
    let real_dict = b"value-0000-value-0001-value-0002 shared prefix corpus".repeat(4);
    let enc = zstd::dict::EncoderDictionary::copy(&real_dict, 3);
    let frame = zstd::bulk::Compressor::with_prepared_dictionary(&enc)
        .unwrap()
        .compress(original)
        .unwrap();
    let mut block = Vec::new();
    encode_varint32(&mut block, original.len() as u32);
    block.extend_from_slice(&frame);

    let mut ctx = DecompressContext::new().unwrap();
    let err = ctx.decompress(&block, CompressionType::Zstd, Some(&prepared));
    assert!(
        err.is_err(),
        "zstd decompression with a corrupt dict must return Err"
    );
}

#[test]
fn test_snappy_roundtrip() {
    let original = b"hello world, this is test data for snappy compression";
    let mut encoder = snap::raw::Encoder::new();
    let compressed = encoder.compress_vec(original).unwrap();
    let decompressed = decompress(&compressed, CompressionType::Snappy, None).unwrap();
    assert_eq!(decompressed, original);
}

#[test]
fn test_snappy_rejects_oversized_decompressed_len() {
    let mut encoded = Vec::new();
    let too_large = MAX_DECOMPRESSED_SIZE + 1;
    let mut value = too_large;
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        encoded.push(byte);
        if value == 0 {
            break;
        }
    }

    let err = decompress(&encoded, CompressionType::Snappy, None).unwrap_err();
    assert!(
        matches!(err, Error::Decompression(ref message) if message.contains("size too large")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_lz4_roundtrip() {
    let original = b"hello world, this is test data for lz4 compression";
    let compressed = lz4_flex::compress(original);
    // Prepend RocksDB-style varint32 decompressed size
    let mut rocksdb_format = Vec::new();
    encode_varint32(&mut rocksdb_format, original.len() as u32);
    rocksdb_format.extend_from_slice(&compressed);
    let decompressed = decompress(&rocksdb_format, CompressionType::Lz4, None).unwrap();
    assert_eq!(decompressed, original);
}

#[test]
#[cfg_attr(miri, ignore = "exercises the zstd C library")]
fn test_zstd_rejects_oversized_size_prefix() {
    let mut oversized = Vec::new();
    encode_varint32(&mut oversized, 0);
    let too_large = MAX_DECOMPRESSED_SIZE + 1;
    oversized.clear();
    let mut value = too_large;
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        oversized.push(byte);
        if value == 0 {
            break;
        }
    }
    oversized.extend_from_slice(b"not-used");

    let err = decompress(&oversized, CompressionType::Zstd, None).unwrap_err();
    assert!(
        matches!(err, Error::Decompression(ref message) if message.contains("size too large")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_lz4_rejects_oversized_size_prefix() {
    let mut oversized = Vec::new();
    let too_large = MAX_DECOMPRESSED_SIZE + 1;
    let mut value = too_large;
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        oversized.push(byte);
        if value == 0 {
            break;
        }
    }
    oversized.extend_from_slice(b"not-used");

    let err = decompress(&oversized, CompressionType::Lz4, None).unwrap_err();
    assert!(
        matches!(err, Error::Decompression(ref message) if message.contains("size too large")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_lz4hc_roundtrip() {
    // LZ4HC uses the same decompression path as LZ4
    let original = b"hello world, this is test data for lz4hc compression";
    let compressed = lz4_flex::compress(original);
    let mut rocksdb_format = Vec::new();
    encode_varint32(&mut rocksdb_format, original.len() as u32);
    rocksdb_format.extend_from_slice(&compressed);
    let decompressed = decompress(&rocksdb_format, CompressionType::Lz4hc, None).unwrap();
    assert_eq!(decompressed, original);
}

#[test]
fn test_lz4_dict_roundtrip() {
    // Simulate LZ4+dict: compress with dictionary, decompress with dictionary.
    let original = b"hello world field_id field_id this is test data for lz4 dict compression";
    let dict = b"hello world field_id this is common prefix data used as dictionary bytes";

    // Compress with lz4_flex + dictionary
    let compressed = lz4_flex::block::compress_with_dict(original, dict);

    // Prepend RocksDB-style varint32 decompressed size
    let mut rocksdb_format = Vec::new();
    encode_varint32(&mut rocksdb_format, original.len() as u32);
    rocksdb_format.extend_from_slice(&compressed);

    // Decompress with dictionary via our decompress() function
    let prepared = PreparedDict::new(dict);
    let decompressed = decompress(&rocksdb_format, CompressionType::Lz4, Some(&prepared)).unwrap();
    assert_eq!(decompressed, original);
}

#[test]
fn test_unsupported_compression() {
    let data = b"data";
    assert!(decompress(data, CompressionType::Zlib, None).is_err());
}

#[test]
#[cfg_attr(miri, ignore = "exercises the zstd C library")]
fn test_decompress_context_zstd_roundtrip() {
    let original = b"hello world, this is test data for zstd compression via context";
    let compressed = zstd::encode_all(&original[..], 3).unwrap();
    let mut rocksdb_format = Vec::new();
    encode_varint32(&mut rocksdb_format, original.len() as u32);
    rocksdb_format.extend_from_slice(&compressed);

    let mut ctx = DecompressContext::new().unwrap();
    let decompressed = ctx
        .decompress(&rocksdb_format, CompressionType::Zstd, None)
        .unwrap();
    assert_eq!(decompressed, original);

    // Second call reuses the context
    let decompressed2 = ctx
        .decompress(&rocksdb_format, CompressionType::Zstd, None)
        .unwrap();
    assert_eq!(decompressed2, original);
}

#[test]
#[cfg_attr(miri, ignore = "exercises the zstd C library")]
fn test_decompress_context_zstd_dict_roundtrip() {
    let original = b"hello world field_id field_id zstd dict compression context test";
    let dict = b"hello world field_id this is common prefix data used as dictionary bytes";

    let enc_dict = zstd::dict::EncoderDictionary::copy(dict, 3);
    let mut compressor = zstd::bulk::Compressor::with_prepared_dictionary(&enc_dict).unwrap();
    let compressed = compressor.compress(original).unwrap();

    let mut rocksdb_format = Vec::new();
    encode_varint32(&mut rocksdb_format, original.len() as u32);
    rocksdb_format.extend_from_slice(&compressed);

    let prepared = PreparedDict::new(dict);
    let mut ctx = DecompressContext::new().unwrap();
    let decompressed = ctx
        .decompress(&rocksdb_format, CompressionType::Zstd, Some(&prepared))
        .unwrap();
    assert_eq!(decompressed, original);

    // Reuse with same dict
    let decompressed2 = ctx
        .decompress(&rocksdb_format, CompressionType::Zstd, Some(&prepared))
        .unwrap();
    assert_eq!(decompressed2, original);
}

#[test]
fn test_decompress_context_lz4_dict_roundtrip() {
    let original = b"hello world field_id field_id lz4 dict context test data";
    let dict = b"hello world field_id this is common prefix data used as dictionary bytes";

    let compressed = lz4_flex::block::compress_with_dict(original, dict);
    let mut rocksdb_format = Vec::new();
    encode_varint32(&mut rocksdb_format, original.len() as u32);
    rocksdb_format.extend_from_slice(&compressed);

    let prepared = PreparedDict::new(dict);
    let mut ctx = DecompressContext::new().unwrap();
    let decompressed = ctx
        .decompress(&rocksdb_format, CompressionType::Lz4, Some(&prepared))
        .unwrap();
    assert_eq!(decompressed, original);
}

#[test]
fn test_decompress_context_snappy_roundtrip() {
    let original = b"hello world, snappy compression via context test data";
    let mut encoder = snap::raw::Encoder::new();
    let compressed = encoder.compress_vec(original).unwrap();

    let mut ctx = DecompressContext::new().unwrap();
    let decompressed = ctx
        .decompress(&compressed, CompressionType::Snappy, None)
        .unwrap();
    assert_eq!(decompressed, original);
}

#[test]
#[cfg_attr(miri, ignore = "exercises the zstd C library (mixed codec path)")]
fn test_decompress_context_mixed_codecs() {
    // Verify that switching between codecs works correctly with the same context.
    let mut ctx = DecompressContext::new().unwrap();

    // Snappy
    let original = b"snappy test data for mixed codec test";
    let mut encoder = snap::raw::Encoder::new();
    let snappy_data = encoder.compress_vec(original).unwrap();
    let result = ctx
        .decompress(&snappy_data, CompressionType::Snappy, None)
        .unwrap();
    assert_eq!(result, original);

    // Zstd (no dict)
    let original2 = b"zstd test data for mixed codec test";
    let compressed = zstd::encode_all(&original2[..], 3).unwrap();
    let mut rocksdb_format = Vec::new();
    encode_varint32(&mut rocksdb_format, original2.len() as u32);
    rocksdb_format.extend_from_slice(&compressed);
    let result2 = ctx
        .decompress(&rocksdb_format, CompressionType::Zstd, None)
        .unwrap();
    assert_eq!(result2, original2);

    // LZ4 (no dict)
    let original3 = b"lz4 test data for mixed codec test";
    let compressed3 = lz4_flex::compress(original3);
    let mut rocksdb_format3 = Vec::new();
    encode_varint32(&mut rocksdb_format3, original3.len() as u32);
    rocksdb_format3.extend_from_slice(&compressed3);
    let result3 = ctx
        .decompress(&rocksdb_format3, CompressionType::Lz4, None)
        .unwrap();
    assert_eq!(result3, original3);
}

/// Under Miri the zstd C library is stubbed out. Every zstd path must fail
/// with the stub's `Error::Decompression`, not succeed, abort, or fail some
/// other way: owned and buffered, with and without a prepared dictionary.
/// The fuzz seed replay discards results, so this is what pins the stub down.
#[cfg(miri)]
#[test]
fn test_zstd_paths_report_the_miri_stub_error() {
    fn is_stub_error<T>(r: &Result<T>) -> bool {
        matches!(r, Err(Error::Decompression(msg)) if msg.contains("unavailable under Miri"))
    }

    let mut block = Vec::new();
    encode_varint32(&mut block, 16);
    block.extend_from_slice(&[0u8; 8]);
    let dict = PreparedDict::new(b"dictionary-bytes");
    let mut ctx = DecompressContext::new().unwrap();

    for d in [None, Some(&dict)] {
        assert!(is_stub_error(&ctx.decompress(
            &block,
            CompressionType::Zstd,
            d
        )));
        assert!(is_stub_error(&ctx.decompress_into_buf(
            &block,
            CompressionType::Zstd,
            d
        )));
    }
    assert!(is_stub_error(&dict.decoder_dict()));
}
