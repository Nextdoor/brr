package com.brr.producer

import org.rocksdb.{
  BlockBasedTableConfig,
  BloomFilter,
  Cache,
  CompressionType,
  DataBlockIndexType,
  IndexType,
  Options
}

/**
 * Shared SST file configuration used by BrrWriter.
 */
private[producer] object SstOptions {

  val supportedAlgorithms: Set[String] = Set("none", "snappy", "zlib", "lz4", "lz4hc", "zstd")

  /**
   * Create RocksDB Options configured for BRR SST files.
   *
   * Standard configuration: two-level index, partitioned bloom filters,
   * 4KB metadata blocks. Caller is responsible for closing the returned Options.
   *
   * Data blocks carry a hash index (kDataBlockBinaryAndHash) so a point lookup
   * hashes the key straight to a restart point instead of binary-searching the
   * restart array (log2(num_restarts) full-key compares). The hash bucket lands
   * on a restart point, not the exact entry, so the reader still walks forward
   * within that one restart interval; block_restart_interval is left at
   * RocksDB's default of 16, so the index removes the binary search while the
   * in-interval scan is unchanged.
   *
   * When `dictBufferCache` is non-null it is attached as the block cache. With
   * dictionary compression, RocksDB buffers uncompressed data blocks in memory
   * to gather dictionary-training samples; for SstFileWriter that buffering is
   * unbounded (it passes target_file_size=0, so the only bound is
   * compression_opts.max_dict_buffer_bytes, which the RocksDB JNI does not
   * expose). Since RocksDB 6.25 this buffering is charged to the block cache,
   * so a strict-capacity cache forces RocksDB to stop buffering and
   * stream-compress once full, bounding native memory. The cache is owned and
   * closed by the caller (Options.close() does not close an attached cache).
   *
   * When `blockAlign` is true, every data block is padded to a block-size
   * boundary (RocksDB's `block_align` table option) so a random block read on
   * the serving side costs exactly one device page instead of straddling two.
   * Alignment only makes sense for uncompressed blocks — RocksDB rejects the
   * combination with compression at table-build time — so this requires
   * `compression == "none"`. Aligned tables also drop index-value delta
   * encoding (the padding breaks offset inference); the brr reader accepts
   * both encodings.
   *
   * `bloomBitsPerKey` sets the bits-per-key of the partitioned bloom filter
   * policy. A value at or below zero installs no filter policy at all: the
   * SST files carry no filter blocks, the brr reader always reads the
   * resolved data block (so absent-key lookups cost a block read), the files
   * are smaller, and the serving side pins no filter memory. Disabling is
   * only appropriate for keyspaces whose lookups are almost exclusively
   * present keys. Lower positive values trade a higher false-positive rate
   * (one extra block read per false positive) for less filter memory.
   */
  def create(
      compression: String,
      dictBufferCache: Cache = null,
      blockAlign: Boolean = false,
      bloomBitsPerKey: Int = 10
  ): Options = {
    require(
      !blockAlign || getCompressionType(compression) == CompressionType.NO_COMPRESSION,
      s"blockAlign requires compression 'none'; got '$compression'."
    )

    val opts = new Options()
    opts.setCompressionType(getCompressionType(compression))

    val tableConfig = new BlockBasedTableConfig()
    tableConfig.setIndexType(IndexType.kTwoLevelIndexSearch)
    if (bloomBitsPerKey > 0) {
      tableConfig.setFilterPolicy(new BloomFilter(bloomBitsPerKey.toDouble, false))
      tableConfig.setPartitionFilters(true)
    }
    tableConfig.setMetadataBlockSize(4096)
    tableConfig.setDataBlockIndexType(DataBlockIndexType.kDataBlockBinaryAndHash)
    if (blockAlign) {
      tableConfig.setBlockAlign(true)
    }
    if (dictBufferCache != null) {
      tableConfig.setBlockCache(dictBufferCache)
    }
    opts.setTableFormatConfig(tableConfig)

    opts
  }

  def getCompressionType(algo: String): CompressionType = algo match {
    case "none"   => CompressionType.NO_COMPRESSION
    case "snappy" => CompressionType.SNAPPY_COMPRESSION
    case "zlib"   => CompressionType.ZLIB_COMPRESSION
    case "lz4"    => CompressionType.LZ4_COMPRESSION
    case "lz4hc"  => CompressionType.LZ4HC_COMPRESSION
    case "zstd"   => CompressionType.ZSTD_COMPRESSION
    case other =>
      throw new IllegalArgumentException(
        s"Unknown compression algorithm: '$other'. " +
          s"Supported: ${supportedAlgorithms.toSeq.sorted.mkString(", ")}."
      )
  }
}
