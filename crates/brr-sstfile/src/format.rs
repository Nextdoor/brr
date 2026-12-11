//! SST file format types.

/// A handle to a block within an SST file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockHandle {
    pub offset: u64,
    pub size: u64,
}

impl BlockHandle {
    pub const NULL: Self = Self {
        offset: u64::MAX,
        size: u64::MAX,
    };

    pub fn is_null(&self) -> bool {
        self.offset == u64::MAX && self.size == u64::MAX
    }
}

/// SST file footer (last 53 bytes of file).
///
/// Two layouts depending on format version:
/// - v1-v5: `[1B checksum][handles (40B padded)][4B version][8B magic]`
///   where handles = `[metaindex varint pair][index varint pair][padding]`
/// - v6: `[1B checksum][4B ext_magic][4B footer_cksum][4B base_ctx_cksum][4B metaindex_size][24B padding][4B version][8B magic]`
///   Index handle is found in metaindex block under `"rocksdb.index"`.
#[derive(Debug, Clone)]
pub struct Footer {
    pub checksum_type: ChecksumType,
    pub metaindex_handle: BlockHandle,
    /// Null for format_version >= 6 (stored in metaindex instead).
    pub index_handle: BlockHandle,
    pub version: u32,
    /// Base context checksum for format_version >= 6.
    pub base_context_checksum: u32,
}

/// RocksDB magic number for BlockBased table format.
pub const TABLE_MAGIC_NUMBER: u64 = 0x88e2_41b7_85f4_cff7;

/// Footer length in bytes.
pub const FOOTER_LEN: usize = 53;

/// Extended magic bytes at start of v6 Part2.
pub const EXTENDED_MAGIC: [u8; 4] = [0x3e, 0x00, 0x7a, 0x00];

/// Format version 5 (RocksDB).
pub const FORMAT_VERSION_5: u32 = 5;

/// Format version 6 (RocksDB 8.x default, context checksums, index in metaindex).
pub const FORMAT_VERSION_6: u32 = 6;

/// Format version 7 (RocksDB 9.x, identical footer to v6).
pub const FORMAT_VERSION_7: u32 = 7;

/// Name of the index block entry in the metaindex (format_version >= 6).
pub const INDEX_BLOCK_NAME: &[u8] = b"rocksdb.index";

/// Name of the compression dictionary block in the metaindex.
pub const COMPRESSION_DICT_BLOCK_NAME: &[u8] = b"rocksdb.compression_dict";

/// Name of the range deletion block in the metaindex.
pub const RANGE_DEL_BLOCK_NAME: &[u8] = b"rocksdb.range_del";

/// Name of the properties block in the metaindex.
pub const PROPERTIES_BLOCK_NAME: &[u8] = b"rocksdb.properties";

/// Name of the full (non-partitioned) bloom filter block in the metaindex.
pub const FULL_FILTER_BLOCK_NAME: &[u8] = b"fullfilter.rocksdb.BuiltinBloomFilter";

/// Name of the partitioned bloom filter index block in the metaindex.
pub const PARTITIONED_FILTER_BLOCK_NAME: &[u8] = b"partitionedfilter.rocksdb.BuiltinBloomFilter";

/// Property key for the block-based table index type (u32 LE in properties block).
pub const INDEX_TYPE_PROPERTY: &[u8] = b"rocksdb.block.based.table.index.type";

/// RocksDB `BlockBasedTableOptions::IndexType::kTwoLevelIndexSearch` value.
pub const INDEX_TYPE_TWO_LEVEL: u32 = 2;

/// Checksum type used in SST files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ChecksumType {
    NoChecksum = 0,
    Crc32c = 1,
    XXHash = 2,
    XXHash64 = 3,
    XXH3 = 4,
}

impl ChecksumType {
    pub fn from_byte(b: u8) -> crate::Result<Self> {
        match b {
            0 => Ok(Self::NoChecksum),
            1 => Ok(Self::Crc32c),
            2 => Ok(Self::XXHash),
            3 => Ok(Self::XXHash64),
            4 => Ok(Self::XXH3),
            _ => Err(crate::Error::Format(format!("unknown checksum type: {b}"))),
        }
    }
}

/// Compression type for data blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CompressionType {
    None = 0,
    Snappy = 1,
    Zlib = 2,
    Bz2 = 3,
    Lz4 = 4,
    Lz4hc = 5,
    Xpress = 6,
    Zstd = 7,
    ZstdNotFinal = 0x40,
    Disable = 0xFF,
}

impl CompressionType {
    pub fn from_byte(b: u8) -> crate::Result<Self> {
        match b {
            0 => Ok(Self::None),
            1 => Ok(Self::Snappy),
            2 => Ok(Self::Zlib),
            3 => Ok(Self::Bz2),
            4 => Ok(Self::Lz4),
            5 => Ok(Self::Lz4hc),
            6 => Ok(Self::Xpress),
            7 => Ok(Self::Zstd),
            0x40 => Ok(Self::ZstdNotFinal),
            0xFF => Ok(Self::Disable),
            _ => Err(crate::Error::UnsupportedCompression(b)),
        }
    }
}

/// Block trailer appended after each block: [compression_type: 1B][checksum: 4B]
pub const BLOCK_TRAILER_LEN: usize = 5;

/// Bit 31 of the data block footer indicates a hash index is present.
///
/// When set, the block layout is:
/// `[entries][restarts][hash_buckets (1B each)][num_buckets (u16 LE)][packed_footer (u32 LE)]`
///
/// The packed footer's lower 28 bits store num_restarts.
pub const DATA_BLOCK_HASH_INDEX_BIT: u32 = 1_u32 << 31;

/// Bit 29 indicates RocksDB's "uniform keys" optimization.
///
/// `brr-sstfile` does not support this feature and rejects blocks that set it.
pub const DATA_BLOCK_UNIFORM_KEYS_BIT: u32 = 1_u32 << 29;

/// Bit 28 indicates separated key/value storage within a data block.
///
/// `brr-sstfile` does not support this feature and rejects blocks that set it.
pub const DATA_BLOCK_SEPARATED_KV_BIT: u32 = 1_u32 << 28;

/// Bits that are currently unsupported or reserved by RocksDB.
pub const DATA_BLOCK_UNSUPPORTED_FEATURE_BITS: u32 =
    DATA_BLOCK_UNIFORM_KEYS_BIT | DATA_BLOCK_SEPARATED_KV_BIT | (1_u32 << 30);

/// Mask for extracting num_restarts from a packed data block footer.
pub const NUM_RESTARTS_MASK: u32 = (1_u32 << 28) - 1;

/// Maximum block size that can use hash index (64 KiB).
///
/// Blocks larger than this are assumed to NOT have a hash index,
/// for backward compatibility with legacy blocks that may have
/// num_restarts >= 2^31.
pub const MAX_BLOCK_SIZE_SUPPORTED_BY_HASH_INDEX: usize = 1 << 16;
