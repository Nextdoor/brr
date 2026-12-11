package com.brr.producer

import com.github.luben.zstd.ZstdCompressCtx
import org.slf4j.Logger

private[producer] object ValueCompressor {

  /** zstd compression level. */
  val Level = 15

  /**
   * Values whose raw size is at or below this floor are stored uncompressed,
   * without attempting compression. 90 bytes is a safe default we picked, not
   * a measured break-even point.
   */
  val CompressFloorBytes = 90

  /** Standalone zstd frame magic; clients sniff this prefix to decompress. */
  val ZstdMagic: Array[Byte] = Array(0x28, 0xb5, 0x2f, 0xfd).map(_.toByte)

  /**
   * One compressor per Spark task, shared across every slot group and sink
   * that task writes, or null when value compression is disabled, leaving the
   * write path unchanged (mirrors [[SstPartitionWriter.newDictBufferCache]]).
   * Per-task sharing is safe because writing within a task is single-threaded.
   * The caller owns the lifecycle and must call [[ValueCompressor.finish]]
   * after all sinks are closed.
   */
  def create(config: WriterConfig): ValueCompressor =
    if (config.compressValues) new ValueCompressor() else null
}

/**
 * Compresses individual values as standalone zstd frames: a value whose raw
 * size exceeds [[ValueCompressor.CompressFloorBytes]] is compressed at
 * [[ValueCompressor.Level]] and stored compressed only when the frame is
 * strictly smaller than the raw value. The serving side returns stored bytes
 * verbatim; clients recognize the zstd frame magic and decompress.
 *
 * Holds a reusable native compression context so the per-value cost is the
 * compression itself, not context setup; not thread-safe.
 */
private[producer] final class ValueCompressor extends AutoCloseable {

  private val ctx = new ZstdCompressCtx().setLevel(ValueCompressor.Level)

  private var valuesCompressed = 0L
  private var valuesTooSmall = 0L
  private var valuesNotSmaller = 0L
  private var rawValueBytes = 0L
  private var storedValueBytes = 0L

  /**
   * Returns the bytes to store for `raw`: a zstd frame iff the raw size
   * exceeds the floor and the frame is strictly smaller, else `raw` itself.
   */
  def transform(raw: Array[Byte]): Array[Byte] = {
    rawValueBytes += raw.length
    val stored =
      if (raw.length <= ValueCompressor.CompressFloorBytes) {
        valuesTooSmall += 1
        raw
      } else {
        val frame = ctx.compress(raw)
        if (frame.length < raw.length) {
          valuesCompressed += 1
          frame
        } else {
          valuesNotSmaller += 1
          raw
        }
      }
    storedValueBytes += stored.length
    stored
  }

  /**
   * Logs the per-task summary and releases the native context. Closing is
   * unconditional so a logging failure can never leak native memory.
   */
  def finish(logger: Logger, partitionId: Int): Unit =
    try logSummary(logger, partitionId)
    finally close()

  /** Logs one per-task summary of what this compressor did. */
  def logSummary(logger: Logger, partitionId: Int): Unit = {
    val ratio =
      if (storedValueBytes > 0) f"${rawValueBytes.toDouble / storedValueBytes}%.2f" else "n/a"
    logger.info(
      s"Value compression summary (partition $partitionId): " +
        s"compressed=$valuesCompressed tooSmall=$valuesTooSmall notSmaller=$valuesNotSmaller " +
        s"rawValueBytes=$rawValueBytes storedValueBytes=$storedValueBytes ratio=$ratio"
    )
  }

  override def close(): Unit = ctx.close()
}
