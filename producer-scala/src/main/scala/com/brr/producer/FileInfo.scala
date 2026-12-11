package com.brr.producer

import java.nio.charset.StandardCharsets
import java.util.Base64

/**
 * Metadata about a generated SST file.
 *
 * @param slotGroupId The slot group this file belongs to (internal routing ID)
 * @param path Full path to the SST file (e.g., s3://bucket/data/ns/00000_16383/ns-v1.sst)
 * @param checksum SHA256 checksum in format "sha256:<64 hex chars>"
 * @param sizeBytes File size in bytes
 */
case class FileInfo(
    slotGroupId: Int,
    path: String,
    checksum: String,
    sizeBytes: Long
)

object FileInfo {
  private val encoder = Base64.getUrlEncoder.withoutPadding()
  private val decoder = Base64.getUrlDecoder

  /**
   * Encode FileInfo into a classloader-neutral String for Spark accumulators.
   */
  def toAccumulatorValue(fileInfo: FileInfo): String = {
    val encodedPath = encoder.encodeToString(fileInfo.path.getBytes(StandardCharsets.UTF_8))
    val encodedChecksum = encoder.encodeToString(fileInfo.checksum.getBytes(StandardCharsets.UTF_8))
    s"${fileInfo.slotGroupId}:${fileInfo.sizeBytes}:$encodedPath:$encodedChecksum"
  }

  /**
   * Decode FileInfo from accumulator String payload.
   */
  def fromAccumulatorValue(payload: String): FileInfo = {
    val parts = payload.split(":", 4)
    if (parts.length != 4) {
      throw new IllegalArgumentException(
        s"Invalid FileInfo accumulator payload; expected 4 parts, got ${parts.length}."
      )
    }

    val slotGroupId = try {
      parts(0).toInt
    } catch {
      case _: NumberFormatException =>
        throw new IllegalArgumentException(s"Invalid slotGroupId in FileInfo payload: '${parts(0)}'.")
    }

    val sizeBytes = try {
      parts(1).toLong
    } catch {
      case _: NumberFormatException =>
        throw new IllegalArgumentException(s"Invalid sizeBytes in FileInfo payload: '${parts(1)}'.")
    }

    val path =
      new String(decoder.decode(parts(2)), StandardCharsets.UTF_8)
    val checksum =
      new String(decoder.decode(parts(3)), StandardCharsets.UTF_8)

    FileInfo(
      slotGroupId = slotGroupId,
      path = path,
      checksum = checksum,
      sizeBytes = sizeBytes
    )
  }
}

/**
 * Configuration for the SST writer.
 *
 * @param keyspace Keyspace name
 * @param version Version string (e.g., "v20240115-001")
 * @param outputPath Base output path (e.g., "s3://bucket/brr")
 * @param targetSstSize Target SST file size in bytes before splitting
 * @param numSlotGroups Total number of slot groups
 * @param compression Compression algorithm (none, snappy, zlib, lz4, lz4hc, zstd)
 * @param maxKeySize Maximum key size in bytes (default 1 MiB, matching the storage spec)
 * @param maxValueSize Maximum value size in bytes (default 5 MiB, matching the default-shared cluster's max_value_size)
 * @param compressionDictBytes Maximum dictionary size in bytes for dictionary compression (0 = disabled)
 * @param dictTrainBytes Maximum training data size for dictionary trainer (0 = disabled).
 *                       Despite the RocksDB API name (setZStdMaxTrainBytes), this controls
 *                       dictionary training for all algorithms including LZ4 and Zstd.
 * @param dictBufferCacheBytes Per-Spark-task cap (bytes) on in-memory buffering of
 *                       uncompressed blocks while gathering dictionary-training samples.
 *                       Only applies when compressionDictBytes > 0. Bounds peak native
 *                       memory to roughly this value plus a per-writer working set; without
 *                       it, SstFileWriter buffers the entire (uncompressed) slot group and
 *                       can OOM the executor. 0 disables the cap (legacy unbounded behavior).
 * @param blockAlign Pad every data block to a block-size boundary (RocksDB's
 *                       block_align table option) so a random block read on the serving
 *                       side costs exactly one device page. Requires compression "none".
 * @param bloomBitsPerKey Bits per key for the partitioned bloom filter policy on the
 *                       generated SST files. A value at or below zero writes no filter
 *                       blocks; the brr reader then always reads the resolved data block,
 *                       so absent-key lookups pay a block read. Disabling is only
 *                       appropriate for keyspaces queried almost exclusively with present
 *                       keys; lower positive values trade a higher false-positive rate for
 *                       less filter memory.
 * @param compressValues Store each value whose raw size exceeds 90 bytes as a
 *                       standalone zstd frame (level 15) when that frame is strictly
 *                       smaller than the raw value; smaller or incompressible values
 *                       are stored raw. The server returns stored bytes verbatim and
 *                       clients sniff the zstd frame magic to decompress. maxValueSize
 *                       applies to the stored (possibly compressed) bytes, and the
 *                       content digest that names each SST file hashes stored bytes, so
 *                       filenames stay stable across reruns on the same runtime;
 *                       upgrading the runtime's zstd library may change compressed
 *                       bytes and therefore filenames.
 */
case class WriterConfig(
    keyspace: String,
    version: String,
    outputPath: String,
    targetSstSize: Long,
    numSlotGroups: Int,
    compression: String,
    maxKeySize: Int = 1024 * 1024,
    maxValueSize: Int = 5 * 1024 * 1024,
    compressionDictBytes: Int = 0,
    dictTrainBytes: Int = 0,
    dictBufferCacheBytes: Long = WriterConfig.DefaultDictBufferCacheBytes,
    blockAlign: Boolean = false,
    bloomBitsPerKey: Int = 10,
    compressValues: Boolean = false
) extends Serializable

object WriterConfig {
  // Default cap on dictionary-sampling buffer memory per Spark task. Sized to
  // keep a representative training sample for the (small) embedded dictionary
  // while bounding peak native memory to a few hundred MiB per task — far below
  // the multi-GiB, slot-group-sized buffering that occurs uncapped.
  val DefaultDictBufferCacheBytes: Long = 128L * 1024 * 1024 // 128 MiB
}
