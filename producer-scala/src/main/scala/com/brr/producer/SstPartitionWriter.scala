package com.brr.producer

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.Row
import org.rocksdb.{Cache, CompressionOptions, EnvOptions, LRUCache, Options, RocksDBException, SstFileWriter}
import org.slf4j.LoggerFactory

import java.io.File
import java.net.URI
import java.nio.ByteBuffer
import java.security.MessageDigest
import scala.collection.mutable

/**
 * Writes SST files on Spark executors.
 *
 * This runs inside mapPartitions and writes RocksDB SST files directly
 * on executors, then copies them to the destination filesystem (S3/HDFS).
 */
object SstPartitionWriter {

  private val logger = LoggerFactory.getLogger(SstPartitionWriter.getClass)

  // Upper bound on how many key bytes are rendered in an oversize-entry
  // diagnostic. Keys can be up to maxKeySize (1 MiB by default), so the
  // preview is capped to keep a single rejected row from flooding executor
  // logs; the full key length is always reported alongside the preview.
  private val KeyDiagnosticsPreviewBytes = 1024

  /**
   * Render a key for an oversize-entry diagnostic: a best-effort UTF-8 view
   * plus a hex encoding of the same (bounded) prefix, with the full byte
   * length. Hex is always unambiguous; the UTF-8 view is a convenience for
   * the common case of printable string keys.
   */
  private[producer] def formatKeyForDiagnostics(key: Array[Byte]): String = {
    val previewLen = math.min(key.length, KeyDiagnosticsPreviewBytes)
    val previewBytes = key.take(previewLen)
    val hex = previewBytes.map("%02x".format(_)).mkString
    val utf8 = new String(previewBytes, "UTF-8")
    val extent =
      if (key.length > previewLen) s"first $previewLen of ${key.length} bytes"
      else s"${key.length} bytes"
    s"utf8='$utf8' hex=$hex ($extent)"
  }

  /**
   * One strict-capacity block cache per Spark task, shared across that task's
   * sinks (and rolled files). Used only to bound dictionary-sampling buffering
   * (see [[SstOptions.create]]); returns null when dictionary compression or the
   * cap is disabled, leaving the write path unchanged. Per-task (not shared
   * across tasks) so there is no cross-task lock contention, and writing within
   * a task is single-threaded so the shared-across-sinks case never contends.
   * Caller must close the returned cache after all writers are closed.
   */
  private[producer] def newDictBufferCache(config: WriterConfig): Cache =
    if (config.compressionDictBytes > 0 && config.dictBufferCacheBytes > 0) {
      new LRUCache(config.dictBufferCacheBytes, /*numShardBits=*/ -1, /*strictCapacityLimit=*/ true)
    } else {
      null
    }

  private final class SlotGroupFileSink(
      slotGroupId: Int,
      partitionId: Int,
      config: WriterConfig,
      outputFs: FileSystem,
      dictBufferCache: Cache,
      valueCompressor: ValueCompressor
  ) {
    private val results = mutable.ArrayBuffer[FileInfo]()
    private var writer: SstFileWriter = null
    private var tempFile: File = null
    private var opts: Options = null
    private var envOpts: EnvOptions = null
    private var keyCount = 0
    // Hash of the logical (key, value) stream entering this file, used to name
    // the output file. We do not hash the RocksDB-produced bytes because RocksDB
    // stamps wall-clock times and a session-unique id into every SST, so the
    // same input would yield different file bytes on each run. Hashing the
    // canonical input gives a name that's stable across reruns of the pipeline.
    private var contentDigest: MessageDigest = null
    private val lenBuf = ByteBuffer.allocate(4)

    def write(key: Array[Byte], value: Array[Byte]): Unit = {
      if (writer == null) {
        startNewFile()
      }

      if (key.length > config.maxKeySize) {
        throw oversizeError("Key", key.length, config.maxKeySize, key,
          rawValueSize = value.length, storedValueSize = None)
      }

      // Everything downstream — the value size limit, the put, and the
      // content digest that names the file — sees the stored bytes, so the
      // filename matches the file contents and the limit matches what the
      // serving side's max_value_size will check.
      val storedValue =
        if (valueCompressor != null) valueCompressor.transform(value) else value

      if (storedValue.length > config.maxValueSize) {
        throw oversizeError("Value", storedValue.length, config.maxValueSize, key,
          rawValueSize = value.length, storedValueSize = Some(storedValue.length))
      }

      try {
        writer.put(key, storedValue)
      } catch {
        case e: RocksDBException if e.getMessage != null &&
            e.getMessage.contains("Keys must be added in") =>
          val keyPreview = new String(key.take(100), "UTF-8")
          throw new IllegalArgumentException(
            s"Duplicate or out-of-order key in slot group $slotGroupId: '$keyPreview'. " +
              "Keys must be unique and sorted.", e)
      }

      updateContentDigest(key, storedValue)
      keyCount += 1
    }

    /**
     * Build (and log) a diagnostic for an entry that exceeds the configured
     * key/value size limit. The offending key is included verbatim (bounded
     * preview, see [[formatKeyForDiagnostics]]) so the violating record can be
     * located in the source dataset; the value itself is only reported by size
     * to avoid dumping multi-megabyte payloads into the logs.
     */
    private def oversizeError(
        what: String,
        actual: Int,
        max: Int,
        key: Array[Byte],
        rawValueSize: Int,
        storedValueSize: Option[Int]
    ): IllegalArgumentException = {
      // valueSize is the size the limit is checked against. The stored size is
      // only known once the value has been transformed; the key check runs
      // before that, so it reports the raw value size alone.
      val valueSizeText = storedValueSize match {
        case Some(stored) => s"valueSize=$stored rawValueSize=$rawValueSize"
        case None         => s"valueSize=$rawValueSize"
      }
      val diagnostics =
        s"$what size $actual exceeds max $max bytes in slot group $slotGroupId. " +
          s"keyspace=${config.keyspace} version=${config.version} partition=$partitionId " +
          s"entryIndexInSlotGroup=$keyCount keySize=${key.length} $valueSizeText " +
          s"key=[${formatKeyForDiagnostics(key)}]"
      logger.error(s"BRR rejecting oversize entry: $diagnostics")
      new IllegalArgumentException(diagnostics)
    }

    private def updateContentDigest(key: Array[Byte], value: Array[Byte]): Unit = {
      lenBuf.clear()
      lenBuf.putInt(key.length)
      contentDigest.update(lenBuf.array(), 0, 4)
      contentDigest.update(key)
      lenBuf.clear()
      lenBuf.putInt(value.length)
      contentDigest.update(lenBuf.array(), 0, 4)
      contentDigest.update(value)
    }

    def closeAndCollect(): Seq[FileInfo] = {
      finishFile()
      results.toSeq
    }

    def abort(): Unit = {
      closeResources()
      if (tempFile != null && tempFile.exists()) {
        tempFile.delete()
      }
      tempFile = null
    }

    private def startNewFile(): Unit = {
      tempFile = File.createTempFile("brr-sst-", ".sst")
      tempFile.deleteOnExit()

      opts =
        SstOptions.create(config.compression, dictBufferCache, config.blockAlign, config.bloomBitsPerKey)

      if (config.compressionDictBytes > 0) {
        val compressionOpts = new CompressionOptions()
        compressionOpts.setMaxDictBytes(config.compressionDictBytes)
        compressionOpts.setZStdMaxTrainBytes(config.dictTrainBytes)
        opts.setCompressionOptions(compressionOpts)
      }

      envOpts = new EnvOptions()
      writer = new SstFileWriter(envOpts, opts)
      writer.open(tempFile.getAbsolutePath)
      keyCount = 0
      contentDigest = MessageDigest.getInstance("SHA-256")
    }

    private def finishFile(): Unit = {
      if (writer == null) {
        return
      }

      if (keyCount > 0) {
        writer.finish()
        writer.close()
        writer = null

        val checksum = FileUtils.computeSha256(tempFile)
        val localSizeBytes = tempFile.length()
        val contentHash = contentDigest.digest().map("%02x".format(_)).mkString
        val fileName = s"$contentHash.sst"
        val slotGroupName = HashSlot.slotGroupNameForGroupId(slotGroupId, config.numSlotGroups)
        val destPath = new Path(
          s"${config.outputPath}/$slotGroupName/$fileName"
        )
        val published =
          FileUtils.publishIfAbsent(tempFile, destPath, outputFs, checksum, localSizeBytes)
        tempFile = null

        val normalizedPath = FileUtils.normalizePath(destPath)
        if (published.adopted) {
          // Spark discards the result of the attempt that arrives second, so this is the
          // only record that a duplicate write happened.
          logger.warn(
            s"BRR duplicate write to an already-published SST: slotGroup=$slotGroupId " +
              s"path=$normalizedPath stored=sha256:${published.sha256}/${published.sizeBytes}b " +
              s"local=sha256:$checksum/${localSizeBytes}b"
          )
        }
        results += FileInfo(
          slotGroupId = slotGroupId,
          path = normalizedPath,
          checksum = s"sha256:${published.sha256}",
          sizeBytes = published.sizeBytes
        )
      }

      closeResources()
      if (tempFile != null && tempFile.exists()) {
        tempFile.delete()
      }
      tempFile = null
    }

    private def closeResources(): Unit = {
      if (writer != null) {
        try { writer.close() } catch { case _: Exception => }
        writer = null
      }
      if (opts != null) {
        try { opts.close() } catch { case _: Exception => }
        opts = null
      }
      if (envOpts != null) {
        try { envOpts.close() } catch { case _: Exception => }
        envOpts = null
      }
    }
  }

  /**
   * Writes SST files for a partition.
   *
   * @param rows Iterator of rows with (full_key: Binary, value: Binary)
   * @param slotGroupId The slot group ID for this partition
   * @param config Writer configuration
   * @param hadoopConf Hadoop configuration for filesystem access
   * @param partitionId Spark partition ID, used only for log context.
   * @return Iterator of FileInfo for generated files
   */
  def write(
      rows: Iterator[Row],
      slotGroupId: Int,
      config: WriterConfig,
      hadoopConf: Configuration,
      partitionId: Int
  ): Iterator[FileInfo] = {
    writeKv(toKv(rows), slotGroupId, config, hadoopConf, partitionId)
  }

  /**
   * Like [[write]], but with a caller-owned [[ValueCompressor]] so a task
   * that writes several slot groups shares one compression context.
   */
  def write(
      rows: Iterator[Row],
      slotGroupId: Int,
      config: WriterConfig,
      hadoopConf: Configuration,
      partitionId: Int,
      valueCompressor: ValueCompressor
  ): Iterator[FileInfo] = {
    writeKv(toKv(rows), slotGroupId, config, hadoopConf, partitionId, valueCompressor)
  }

  private def toKv(rows: Iterator[Row]): Iterator[(Array[Byte], Array[Byte])] =
    rows.map(row => (row.getAs[Array[Byte]](0), row.getAs[Array[Byte]](1)))

  /**
   * Writes one sorted key/value stream for a slot group.
   *
   * Rows with a null key or null value are skipped, matching the public
   * DataFrame writer's current behavior. Non-null keys must be strictly sorted
   * in RocksDB bytewise order.
   */
  def writeKv(
      rows: Iterator[(Array[Byte], Array[Byte])],
      slotGroupId: Int,
      config: WriterConfig,
      hadoopConf: Configuration,
      partitionId: Int
  ): Iterator[FileInfo] = {
    val valueCompressor = ValueCompressor.create(config)
    try {
      writeKv(rows, slotGroupId, config, hadoopConf, partitionId, valueCompressor)
    } finally {
      if (valueCompressor != null) valueCompressor.finish(logger, partitionId)
    }
  }

  /**
   * Like [[writeKv]], but with a caller-owned [[ValueCompressor]] (null when
   * value compression is off) so a task that writes several slot groups
   * shares one compression context. The caller must finish the compressor
   * after this returns; the returned iterator is fully materialized.
   */
  def writeKv(
      rows: Iterator[(Array[Byte], Array[Byte])],
      slotGroupId: Int,
      config: WriterConfig,
      hadoopConf: Configuration,
      partitionId: Int,
      valueCompressor: ValueCompressor
  ): Iterator[FileInfo] = {
    require(
      valueCompressor != null || !config.compressValues,
      "compressValues is enabled but no ValueCompressor was supplied"
    )
    org.rocksdb.RocksDB.loadLibrary()
    val outputFs = FileSystem.get(new URI(config.outputPath), hadoopConf)
    val dictBufferCache = newDictBufferCache(config)
    val sink =
      new SlotGroupFileSink(slotGroupId, partitionId, config, outputFs, dictBufferCache, valueCompressor)
    var skippedNullCount = 0L

    try {
      for ((key, value) <- rows) {
        if (key == null || value == null) {
          skippedNullCount += 1
        } else {
          sink.write(key = key, value = value)
        }
      }
      if (skippedNullCount > 0) {
        logger.warn(
          s"Skipped $skippedNullCount rows with null key or value in slot group $slotGroupId " +
            s"(partition $partitionId)."
        )
      }
      sink.closeAndCollect().iterator
    } finally {
      sink.abort()
      // Close the cache only after the writer is closed/aborted (it references the cache).
      if (dictBufferCache != null) dictBufferCache.close()
    }
  }

  /**
   * Writes SST files by selecting slot group per row at write-time.
   *
   * The input rows are expected to have schema:
   *   0 -> key (BinaryType), 1 -> value (BinaryType)
   */
  def writeRowsBySlotGroup(
      rows: Iterator[Row],
      config: WriterConfig,
      hadoopConf: Configuration,
      partitionId: Int,
      slotGroupSelector: Array[Byte] => Int
  ): Iterator[FileInfo] = {
    org.rocksdb.RocksDB.loadLibrary()
    val outputFs = FileSystem.get(new URI(config.outputPath), hadoopConf)
    // One cache per task, shared across every slot group's sink in this task,
    // so the dictionary-sampling buffer is bounded for the task as a whole
    // rather than per open slot group.
    val dictBufferCache = newDictBufferCache(config)
    // One compressor per task, shared across every slot group's sink in this
    // task, so the native compression context is reused across values.
    val valueCompressor = ValueCompressor.create(config)
    val sinksBySlotGroup = mutable.Map.empty[Int, SlotGroupFileSink]
    var skippedNullCount = 0L

    def getSink(slotGroupId: Int): SlotGroupFileSink =
      sinksBySlotGroup.getOrElseUpdate(
        slotGroupId, {
          new SlotGroupFileSink(slotGroupId, partitionId, config, outputFs, dictBufferCache, valueCompressor)
        })

    try {
      for (row <- rows) {
        val key = row.getAs[Array[Byte]](0)
        val value = row.getAs[Array[Byte]](1)
        if (key == null || value == null) {
          skippedNullCount += 1
        } else {
          val slotGroupId = slotGroupSelector(key)
          if (slotGroupId < 0 || slotGroupId >= config.numSlotGroups) {
            throw new IllegalArgumentException(
              s"Computed slot_group_id $slotGroupId is outside expected range [0, ${config.numSlotGroups - 1}]"
            )
          }

          getSink(slotGroupId).write(key = key, value = value)
        }
      }

      if (skippedNullCount > 0) {
        logger.warn(
          s"Skipped $skippedNullCount rows with null key or value (partition $partitionId)."
        )
      }

      // Materialize sink outputs eagerly before leaving this try block.
      // In Scala 2.12, Iterator.toSeq is a lazy Stream; returning an iterator chain here
      // can defer sink.closeAndCollect() until after finally runs and aborts sinks.
      val fileInfos = sinksBySlotGroup
        .toVector
        .sortBy(_._1)
        .flatMap { case (_, sink) => sink.closeAndCollect() }
      fileInfos.iterator
    } finally {
      sinksBySlotGroup.values.foreach(_.abort())
      // Close the cache only after all writers are closed/aborted.
      if (dictBufferCache != null) dictBufferCache.close()
      if (valueCompressor != null) valueCompressor.finish(logger, partitionId)
    }
  }

}
