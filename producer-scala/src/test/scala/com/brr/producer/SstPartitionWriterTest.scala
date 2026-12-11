package com.brr.producer

import org.rocksdb.RocksDB
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class SstPartitionWriterTest extends AnyFunSuite with Matchers {

  RocksDB.loadLibrary()

  private def configWith(compressionDictBytes: Int, dictBufferCacheBytes: Long): WriterConfig =
    WriterConfig(
      keyspace = "ks",
      version = "v1",
      outputPath = "file:///tmp/unused",
      targetSstSize = 1024L,
      numSlotGroups = 64,
      compression = "lz4",
      compressionDictBytes = compressionDictBytes,
      dictBufferCacheBytes = dictBufferCacheBytes
    )

  test("default config enables dictionary compression's buffer cap (non-null cache)") {
    // The default cap must be a real, positive value, and a default WriterConfig
    // with dictionary compression on must produce an actual (non-null) cache —
    // otherwise the OOM mitigation silently does nothing.
    WriterConfig.DefaultDictBufferCacheBytes should be > 0L

    val config = WriterConfig(
      keyspace = "ks",
      version = "v1",
      outputPath = "file:///tmp/unused",
      targetSstSize = 1024L,
      numSlotGroups = 64,
      compression = "lz4",
      compressionDictBytes = 16384 // dictionary on, as the loader configures by default
    )
    config.dictBufferCacheBytes shouldBe WriterConfig.DefaultDictBufferCacheBytes

    val cache = SstPartitionWriter.newDictBufferCache(config)
    try {
      cache should not be null
    } finally {
      if (cache != null) cache.close()
    }
  }

  test("no cache when dictionary compression is disabled") {
    SstPartitionWriter.newDictBufferCache(
      configWith(compressionDictBytes = 0, dictBufferCacheBytes = WriterConfig.DefaultDictBufferCacheBytes)
    ) shouldBe null
  }

  test("cap of 0 opts out (legacy unbounded behavior) even with dictionary on") {
    SstPartitionWriter.newDictBufferCache(
      configWith(compressionDictBytes = 65536, dictBufferCacheBytes = 0L)
    ) shouldBe null
  }
}
