//! Generate seed corpus files for SST block fuzz targets.
//!
//!     rustc generate_corpus.rs -o generate_corpus && ./generate_corpus [output_dir]
//!
//! Optional — the fuzz targets work fine without a seed corpus, but these
//! well-formed blocks give the fuzzer a head start.

fn encode_varint64(buf: &mut Vec<u8>, mut val: u64) {
    loop {
        if val < 0x80 {
            buf.push(val as u8);
            return;
        }
        buf.push((val as u8) | 0x80);
        val >>= 7;
    }
}

/// Build a standard data block (3-varint entries).
fn build_data_block(entries: &[(&[u8], &[u8])], restart_interval: usize) -> Vec<u8> {
    let mut data = Vec::new();
    let mut restarts = Vec::new();
    let mut prev_key: Vec<u8> = Vec::new();

    for (i, (key, value)) in entries.iter().enumerate() {
        if i % restart_interval == 0 {
            restarts.push(data.len() as u32);
            encode_varint64(&mut data, 0);
            encode_varint64(&mut data, key.len() as u64);
            encode_varint64(&mut data, value.len() as u64);
            data.extend_from_slice(key);
            data.extend_from_slice(value);
        } else {
            let shared = prev_key
                .iter()
                .zip(key.iter())
                .take_while(|(a, b)| a == b)
                .count();
            encode_varint64(&mut data, shared as u64);
            encode_varint64(&mut data, (key.len() - shared) as u64);
            encode_varint64(&mut data, value.len() as u64);
            data.extend_from_slice(&key[shared..]);
            data.extend_from_slice(value);
        }
        prev_key = key.to_vec();
    }

    for r in &restarts {
        data.extend_from_slice(&r.to_le_bytes());
    }
    data.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
    data
}

/// Build an index block (2-varint, delta-encoded entries).
/// Values are varint-encoded BlockHandle (offset, size) pairs.
fn build_index_block(entries: &[(&[u8], u64, u64)]) -> Vec<u8> {
    let mut data = Vec::new();
    let restarts = vec![0u32]; // single restart at offset 0

    for (key, offset, size) in entries {
        encode_varint64(&mut data, 0); // shared_len = 0
        encode_varint64(&mut data, key.len() as u64);
        data.extend_from_slice(key);
        encode_varint64(&mut data, *offset);
        encode_varint64(&mut data, *size);
    }

    for r in &restarts {
        data.extend_from_slice(&r.to_le_bytes());
    }
    data.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
    data
}

/// Build a standard-format index block (3-varint entries, each value a full
/// varint-encoded BlockHandle) — the layout of `block_align` tables, whose
/// index values are never delta-encoded.
fn build_standard_index_block(entries: &[(&[u8], u64, u64)]) -> Vec<u8> {
    let mut data = Vec::new();
    let restarts = vec![0u32];

    for (key, offset, size) in entries {
        let mut value = Vec::new();
        encode_varint64(&mut value, *offset);
        encode_varint64(&mut value, *size);

        encode_varint64(&mut data, 0); // shared_len
        encode_varint64(&mut data, key.len() as u64);
        encode_varint64(&mut data, value.len() as u64);
        data.extend_from_slice(key);
        data.extend_from_slice(&value);
    }

    for r in &restarts {
        data.extend_from_slice(&r.to_le_bytes());
    }
    data.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
    data
}

/// Wrap block data with an Arbitrary-compatible prefix for structured input.
/// The Arbitrary derive for `Input { block_data: Vec<u8>, lookup_key: Vec<u8>, ... }`
/// reads: [length as usize][block bytes][length as usize][key bytes]...
/// But since Arbitrary's Vec parsing is complex, we just write raw bytes
/// and let the fuzzer mutate from there.
fn main() {
    let dir = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "corpus".to_string());

    // Data block corpus
    let data_dir = format!("{}/block_data", dir);
    std::fs::create_dir_all(&data_dir).unwrap();

    // Single entry block
    let block = build_data_block(&[(b"key1", b"val1")], 1);
    std::fs::write(format!("{}/single_entry", data_dir), &block).unwrap();

    // Multi-entry block with prefix compression
    let block = build_data_block(
        &[
            (b"apple", b"red"),
            (b"application", b"software"),
            (b"banana", b"yellow"),
            (b"cherry", b"dark_red"),
        ],
        2,
    );
    std::fs::write(format!("{}/multi_entry", data_dir), &block).unwrap();

    // Empty value block
    let block = build_data_block(&[(b"key", b"")], 1);
    std::fs::write(format!("{}/empty_value", data_dir), &block).unwrap();

    // Index block corpus. The block_index target's first input byte selects
    // the index-value encoding (odd = delta-encoded 2-varint, even =
    // full-handle 3-varint, the block_align layout); the block body follows.
    let idx_dir = format!("{}/block_index", dir);
    std::fs::create_dir_all(&idx_dir).unwrap();

    let block = build_index_block(&[(b"separator_a", 0, 4096), (b"separator_b", 4096, 4096)]);
    let mut seed = vec![0x01];
    seed.extend_from_slice(&block);
    std::fs::write(format!("{}/two_partitions", idx_dir), &seed).unwrap();

    let block = build_index_block(&[(b"z", 0, 100)]);
    let mut seed = vec![0x01];
    seed.extend_from_slice(&block);
    std::fs::write(format!("{}/single_partition", idx_dir), &seed).unwrap();

    // Full-handle (non-delta) index block: standard 3-varint entries, the
    // shape block-aligned SSTs produce. Handles are non-contiguous, as
    // alignment padding makes them in real files.
    let block = build_standard_index_block(&[
        (b"separator_a", 0, 3000),
        (b"separator_b", 4096, 900),
        (b"separator_c", 8192, 4000),
    ]);
    let mut seed = vec![0x00];
    seed.extend_from_slice(&block);
    std::fs::write(format!("{}/aligned_full_handles", idx_dir), &seed).unwrap();

    // Decompress corpus — just some small byte sequences
    let dec_dir = format!("{}/decompress", dir);
    std::fs::create_dir_all(&dec_dir).unwrap();
    // A byte that selects Snappy (codec=0) followed by some data
    std::fs::write(format!("{}/snappy_empty", dec_dir), &[0u8, 0]).unwrap();
    std::fs::write(format!("{}/zstd_empty", dec_dir), &[1u8, 0]).unwrap();
    std::fs::write(format!("{}/lz4_empty", dec_dir), &[2u8, 0]).unwrap();

    eprintln!("Generated corpus in {}", dir);
}
