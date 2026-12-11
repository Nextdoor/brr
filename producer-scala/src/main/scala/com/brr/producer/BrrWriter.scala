package com.brr.producer

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.json4s.{Formats, NoTypeHints}
import org.json4s.jackson.Serialization
import org.json4s.jackson.Serialization.write
import org.apache.spark.TaskContext
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.util.SerializableConfiguration
import org.apache.spark.sql.Encoders
import org.apache.spark.sql.functions.col
import org.slf4j.LoggerFactory

import java.net.URI
import scala.collection.JavaConverters._
import scala.util.control.NonFatal

private[producer] case class RangePartitionPlan(
    estimatedInputBytes: Long,
    bySizePartitions: Long,
    fanoutPerSlotGroup: Long,
    rangePartitions: Int
)

/**
 * Main API for writing brr SST files from Spark DataFrames.
 *
 * Usage:
 * {{{
 * BrrWriter(spark)
 *   .keyspace("users")
 *   .version("v20240115")
 *   .numSlotGroups(64)
 *   .write(df, "s3a://bucket/brr/users/v20240115")
 * }}}
 *
 * Output structure (caller controls the base path). Each SST file is named by
 * the lowercase hex SHA-256 of its logical (key, value) input stream, so the
 * same input always produces the same filename — re-running the pipeline for
 * a day yields a stable, non-overlapping file set even though RocksDB itself
 * stamps non-deterministic timestamps into the SST bytes:
 * {{{
 * outputPath/
 *   00000_04095/{sha256}.sst
 *   00000_04095/{sha256}.sst
 *   04096_08191/{sha256}.sst
 *   {keyspace}.json
 * }}}
 *
 * The input DataFrame must have columns:
 * - key: BinaryType - the key bytes
 * - value: BinaryType - the value bytes
 */
class BrrWriter(spark: SparkSession) {

  private val logger = LoggerFactory.getLogger(classOf[BrrWriter])
  private val DefaultTargetRangePartitionBytes: Long = 1024L * 1024 * 1024 // 1GB
  private val MaxFilesForExactFileStats: Int = 4096
  private val MaxFilesForSampledFileStats: Int = 1024

  private var _keyspace: String = _
  private var _version: String = _
  private var _numSlotGroups: Int = 64
  private var _targetSstSize: Long = 1024L * 1024 * 1024 // 1GB default
  private var _targetRangePartitionBytes: Long = DefaultTargetRangePartitionBytes
  private var _compression: String = "none" // default: no compression
  private var _overwrite: Boolean = false
  // maxValueSize defaults to 5 MiB to match the default-shared cluster's
  // serving-side [storage].max_value_size; maxKeySize stays at the brr
  // storage spec's 1 MiB default. Setting either above the target cluster's
  // serving-side limit produces data that reads later reject as oversize
  // (KeyTooLarge / ValueTooLarge).
  private var _maxKeySize: Int = 1024 * 1024
  private var _maxValueSize: Int = 5 * 1024 * 1024
  private var _compressionDictBytes: Int = 0
  private var _dictTrainBytes: Int = 0
  private var _dictBufferCacheBytes: Long = WriterConfig.DefaultDictBufferCacheBytes
  private var _manifestCopyPath: Option[String] = None
  private var _blockAlign: Boolean = false
  private var _bloomBitsPerKey: Int = 10
  private var _compressValues: Boolean = false

  def keyspace(ns: String): BrrWriter = {
    require(ns != null && ns.nonEmpty, "keyspace must not be empty")
    _keyspace = ns
    this
  }

  def version(v: String): BrrWriter = {
    require(v != null && v.nonEmpty, "version must not be empty")
    _version = v
    this
  }

  def numSlotGroups(n: Int): BrrWriter = {
    HashSlot.requireValidSlotGroupCount(n)
    _numSlotGroups = n
    this
  }

  def targetSstSize(bytes: Long): BrrWriter = {
    require(bytes > 0, "targetSstSize must be positive")
    _targetSstSize = bytes
    this
  }

  /**
   * Set target bytes per Spark range partition during write planning.
   *
   * Lower values increase parallelism (more partitions and files), while higher values
   * reduce partition count and shuffle/task overhead.
   */
  def targetRangePartitionBytes(bytes: Long): BrrWriter = {
    require(bytes > 0, "targetRangePartitionBytes must be positive")
    _targetRangePartitionBytes = bytes
    this
  }

  /**
   * Set the compression algorithm for SST files.
   *
   * @param algo Compression algorithm: "none" (default), "snappy", "zlib", "lz4", "lz4hc", "zstd"
   * @return this
   */
  def compression(algo: String): BrrWriter = {
    val valid = Set("none", "snappy", "zlib", "lz4", "lz4hc", "zstd")
    require(valid.contains(algo.toLowerCase),
      s"compression must be one of: ${valid.mkString(", ")}")
    _compression = algo.toLowerCase
    this
  }

  /**
   * Enable dictionary compression.
   *
   * Dictionary compression trains a dictionary from sampled data blocks and stores
   * it in each SST file. This improves compression ratios for values with repeated
   * patterns (e.g., JSON with common field names). The dictionary is embedded in the
   * SST file so readers need no special configuration.
   *
   * Supported with compression algorithms: zstd, lz4, lz4hc. If compression has not
   * been explicitly set, defaults to zstd. LZ4+dict offers ~2x faster decompression
   * than Zstd+dict at a modest compression ratio cost.
   *
   * Recommended: maxDictBytes=16384 (16KB), maxTrainBytes=1638400 (~100x dict size).
   *
   * @param maxDictBytes Maximum dictionary size per SST file in bytes
   * @param maxTrainBytes Maximum training data for the dictionary trainer
   * @return this
   */
  def dictionaryCompression(maxDictBytes: Int, maxTrainBytes: Int): BrrWriter = {
    require(maxDictBytes > 0, "maxDictBytes must be positive")
    require(maxTrainBytes >= 0, "maxTrainBytes must not be negative")
    _compressionDictBytes = maxDictBytes
    _dictTrainBytes = maxTrainBytes
    this
  }

  /**
   * Cap, in bytes, on the in-memory buffer RocksDB uses to gather
   * dictionary-training samples while writing each SST file, applied per Spark
   * task. Only has an effect when dictionary compression is enabled.
   *
   * With dictionary compression, RocksDB's SstFileWriter buffers uncompressed
   * data blocks in memory until the file is finished — and because SstFileWriter
   * sets no target file size, that buffering is otherwise unbounded (it grows to
   * the entire uncompressed slot group, which can OOM the executor). This bounds
   * peak native memory to roughly this value plus a per-writer working set.
   *
   * @param bytes Cap in bytes. 0 disables the cap (legacy unbounded behavior).
   * @return this
   */
  def dictBufferCacheBytes(bytes: Long): BrrWriter = {
    require(bytes >= 0, "dictBufferCacheBytes must not be negative")
    _dictBufferCacheBytes = bytes
    this
  }

  /**
   * Produce block-aligned SST files.
   *
   * Pads every data block to a block-size boundary (RocksDB's `block_align`
   * table option) so a random block read on the serving side costs exactly
   * one device page instead of straddling two. Alignment padding only makes
   * sense for uncompressed blocks — RocksDB rejects the combination with
   * compression at table-build time — so enabling this requires compression
   * "none" (the default) and is incompatible with dictionaryCompression.
   *
   * @param enabled true to pad data blocks to block-size boundaries
   * @return this
   */
  def blockAlign(enabled: Boolean): BrrWriter = {
    _blockAlign = enabled
    this
  }

  /**
   * Set a bloom filter policy on the generated SST files (default true).
   *
   * A value at or below zero writes no filter blocks: the files are smaller
   * and the serving side pins no filter memory, but every absent-key lookup
   * pays a data-block read instead of being rejected in memory. Disabling is
   * only appropriate for keyspaces whose lookups are almost exclusively
   * present keys; keep filters for absent-key-heavy access patterns (e.g.
   * EXISTS probing). Lower positive values trade a higher false-positive rate
   * for less filter memory.
   *
   * @param bits bits per key for the bloom filter; <= 0 omits the filter
   * @return this
   */
  def bloomBitsPerKey(bits: Int): BrrWriter = {
    _bloomBitsPerKey = bits
    this
  }

  /**
   * Compress individual values with zstd before they are written (default false).
   *
   * Each value whose raw size exceeds 90 bytes is compressed as a standalone zstd frame at
   * level 15 and stored compressed only when the frame is strictly smaller
   * than the raw value; other values are stored raw. The serving side returns
   * stored bytes verbatim, so clients must recognize the zstd frame magic
   * (28 B5 2F FD) and decompress.
   *
   * maxValueSize applies to the stored (possibly compressed) bytes. Do not
   * enable for datasets whose values are already compressed upstream; the
   * store-only-if-smaller rule keeps the data correct but the compression
   * attempt wastes CPU.
   *
   * @param enabled true to compress values larger than 90 bytes
   * @return this
   */
  def compressValues(enabled: Boolean): BrrWriter = {
    _compressValues = enabled
    this
  }

  /**
   * Set whether to overwrite existing output directory.
   *
   * By default, write() fails if the output path already exists to prevent
   * accidental data loss. Set to true to delete existing data before writing.
   *
   * @param enabled true to allow overwriting existing output
   * @return this
   */
  def overwrite(enabled: Boolean): BrrWriter = {
    _overwrite = enabled
    this
  }

  /**
   * Set maximum allowed key size in bytes.
   *
   * Keys larger than this limit will cause write() to fail with an exception.
   * Default: 1 MiB (1048576 bytes), matching the brr storage spec. Raising
   * this without also raising the serving side's `[storage].max_user_key_size`
   * will produce data that reads later reject as oversize.
   *
   * @param bytes Maximum key size in bytes
   * @return this
   */
  def maxKeySize(bytes: Int): BrrWriter = {
    require(bytes > 0, "maxKeySize must be positive")
    _maxKeySize = bytes
    this
  }

  /**
   * Set maximum allowed value size in bytes.
   *
   * Values larger than this limit will cause write() to fail with an exception.
   * Default: 5 MiB (5242880 bytes), matching the default-shared cluster's
   * `[storage].max_value_size`. Setting this above the target cluster's
   * serving-side `[storage].max_value_size` will produce data that reads
   * later reject as oversize.
   *
   * @param bytes Maximum value size in bytes
   * @return this
   */
  def maxValueSize(bytes: Int): BrrWriter = {
    require(bytes > 0, "maxValueSize must be positive")
    _maxValueSize = bytes
    this
  }

  /**
   * Set a path to copy the manifest file to after writing.
   *
   * This is useful on Unity Catalog shared clusters where PySpark driver code
   * cannot access S3 directly. The copy happens via Hadoop FileSystem, which
   * gets credentials through UC credential vending.
   *
   * @param path Directory path to copy the manifest to (e.g., "s3a://bucket/latest")
   * @return this
   */
  def manifestCopyPath(path: String): BrrWriter = {
    require(path != null && path.nonEmpty, "manifestCopyPath must not be empty")
    _manifestCopyPath = Some(path)
    this
  }

  /**
   * Write a BRR snapshot from already-sorted Delta table slices.
   *
   * The slice sequence is ordered newest-to-oldest. For duplicate keys across
   * slices, the earliest slice in this sequence wins. Duplicate keys within a
   * single slice are coalesced, with the last row in that slice stream winning;
   * differing duplicate values are logged without failing the export.
   */
  def writeFromSortedSlices(
      table: String,
      slices: Seq[DeltaSlice],
      outputPath: String
  ): WriteResult = {
    require(_keyspace != null, "keyspace must be set")
    require(_version != null, "version must be set")
    require(table != null && table.trim.nonEmpty, "table must not be empty")
    require(slices != null && slices.nonEmpty, "slices must not be empty")
    require(outputPath != null && outputPath.nonEmpty, "outputPath must not be empty")

    val input = SortedSliceExport.canonicalizeAndValidateInputSlices(
      InputSlices(
        sourceType = "deltaTable",
        sourceTable = table,
        slices = slices.map(slice => if (slice == null) null else InputSlice(slice.partitionValues))
      )
    )
    val config = buildWriterConfig(outputPath)
    val planned = SortedSliceExport.plan(spark, input, config)
    prepareOutputPath(outputPath)
    SortedSliceExport.write(
      spark = spark,
      planned = planned,
      config = config,
      manifestCopyPath = _manifestCopyPath
    )
  }

  /**
   * Write the DataFrame to SST files and generate manifest.
   *
   * @param df DataFrame with columns (key: Binary, value: Binary)
   * @param outputPath Base output path (e.g., "s3://bucket/brr")
   * @return WriteResult with manifest path and file count
   */
  def write(df: DataFrame, outputPath: String): WriteResult = {
    require(_keyspace != null, "keyspace must be set")
    require(_version != null, "version must be set")
    require(outputPath != null && outputPath.nonEmpty, "outputPath must not be empty")

    validateSchema(df)
    val config = buildWriterConfig(outputPath)
    prepareOutputPath(outputPath)

    logger.info(
      s"BRR write configuration: keyspace=${config.keyspace} version=${config.version} " +
        s"outputPath=${config.outputPath} overwrite=${_overwrite} numSlotGroups=${config.numSlotGroups} " +
        s"targetSstSize=${config.targetSstSize} targetRangePartitionBytes=${_targetRangePartitionBytes} " +
        s"compression=${config.compression} blockAlign=${config.blockAlign} " +
        s"bloomBitsPerKey=${config.bloomBitsPerKey} " +
        s"maxKeySize=${config.maxKeySize} " +
        s"maxValueSize=${config.maxValueSize} compressionDictBytes=${config.compressionDictBytes} " +
        s"dictTrainBytes=${config.dictTrainBytes} dictBufferCacheBytes=${config.dictBufferCacheBytes} " +
        s"compressValues=${config.compressValues}"
    )

    // Wrap Hadoop config in Spark's SerializableConfiguration so it can be
    // closed over by the foreachPartition lambda without losing @transient fields.
    val serializableHadoopConf = new SerializableConfiguration(spark.sparkContext.hadoopConfiguration)

    // Write SST files on executors.
    // Partition by slot group so all keys for a given slot group land in exactly
    // one Spark partition, producing one SST file per slot group.
    val estimatedInputBytes = estimateInputBytes(df)
    val fileInfosAccumulator = spark.sparkContext.collectionAccumulator[String]("brr-file-infos")

    val keyspaceVal = config.keyspace
    val numSlotGroupsVal = config.numSlotGroups

    // Use typed Dataset.map() instead of udf() to compute slot groups.
    // Unity Catalog rejects ScalaUDF plan nodes but allows typed Dataset
    // operations (map/mapPartitions) which use serialized closures.
    implicit val enc: org.apache.spark.sql.Encoder[(Array[Byte], Array[Byte], Int)] =
      Encoders.tuple(Encoders.BINARY, Encoders.BINARY, Encoders.scalaInt)

    df
      .select(col("key"), col("value"))
      .as[(Array[Byte], Array[Byte])](Encoders.tuple(Encoders.BINARY, Encoders.BINARY))
      .map { case (key, value) =>
        val sg = if (key == null) -1
                 else BrrWriter.computeSlotGroupId(keyspaceVal, numSlotGroupsVal, key)
        (key, value, sg)
      }
      .toDF("key", "value", "_slot_group_id")
      .repartitionByRange(_numSlotGroups, col("_slot_group_id"))
      .sortWithinPartitions(col("key"))
      .select(col("key"), col("value"))
      .foreachPartition { rows: Iterator[Row] =>
        val hadoopConfig = serializableHadoopConf.value
        val partitionId = Option(TaskContext.get()).map(_.partitionId()).getOrElse(-1)
        BrrWriter
          .writePartitionStreamingWithComputedSlotGroup(
            rows,
            config,
            hadoopConfig,
            partitionId
          )
          .foreach { fileInfo => fileInfosAccumulator.add(FileInfo.toAccumulatorValue(fileInfo)) }
      }

    val fileInfos = fileInfosAccumulator.value.asScala.iterator
      .map(FileInfo.fromAccumulatorValue)
      .toSeq
      .groupBy(file => (file.slotGroupId, file.path, file.checksum, file.sizeBytes))
      .keys
      .toSeq
      .map { case (slotGroupId, path, checksum, sizeBytes) =>
        FileInfo(slotGroupId = slotGroupId, path = path, checksum = checksum, sizeBytes = sizeBytes)
      }

    BrrWriteResultBuilder.buildAndWrite(
      spark = spark,
      config = config,
      fileInfos = fileInfos,
      estimatedInputBytes = estimatedInputBytes,
      targetRangePartitionBytes = _targetRangePartitionBytes,
      rangePartitions = _numSlotGroups,
      bySizePartitions = _numSlotGroups.toLong,
      fanoutPerSlotGroup = 1L,
      manifestCopyPath = _manifestCopyPath
    )
  }

  private def buildWriterConfig(outputPath: String): WriterConfig = {
    val resolvedCompression =
      if (_compressionDictBytes > 0 && _compression == "none") "zstd"
      else _compression

    if (_compressionDictBytes > 0) {
      val dictCompatible = Set("zstd", "lz4", "lz4hc")
      require(dictCompatible.contains(resolvedCompression),
        s"Dictionary compression is only supported with zstd, lz4, lz4hc; got $resolvedCompression")
    }

    // RocksDB rejects block_align combined with compression at table-build
    // time; fail here with a clear message instead. Dictionary compression is
    // covered too, since it resolves compression to zstd/lz4/lz4hc above.
    if (_blockAlign) {
      require(resolvedCompression == "none",
        s"blockAlign requires compression 'none'; got $resolvedCompression")
    }

    if (_compressValues && resolvedCompression != "none") {
      logger.warn(
        BrrWriter.combinedCompressionWarning(resolvedCompression, _compressionDictBytes))
    }

    WriterConfig(
      keyspace = _keyspace,
      version = _version,
      outputPath = outputPath,
      targetSstSize = _targetSstSize,
      numSlotGroups = _numSlotGroups,
      compression = resolvedCompression,
      maxKeySize = _maxKeySize,
      maxValueSize = _maxValueSize,
      compressionDictBytes = _compressionDictBytes,
      dictTrainBytes = _dictTrainBytes,
      dictBufferCacheBytes = _dictBufferCacheBytes,
      blockAlign = _blockAlign,
      bloomBitsPerKey = _bloomBitsPerKey,
      compressValues = _compressValues
    )
  }

  private def prepareOutputPath(outputPath: String): Unit = {
    val fs = FileSystem.get(new URI(outputPath), spark.sparkContext.hadoopConfiguration)
    val outputDir = new Path(outputPath)

    if (fs.exists(outputDir)) {
      if (_overwrite) {
        fs.delete(outputDir, true)
      } else {
        throw new IllegalArgumentException(
          s"Output path already exists: $outputPath. Use .overwrite(true) to replace.")
      }
    }
  }

  private def validateSchema(df: DataFrame): Unit = {
    val schema = df.schema
    require(schema.fieldNames.contains("key"),
      "DataFrame must have a 'key' column")
    require(schema.fieldNames.contains("value"),
      "DataFrame must have a 'value' column")

    val keyField = schema("key")
    val valueField = schema("value")

    require(keyField.dataType == org.apache.spark.sql.types.BinaryType,
      s"'key' column must be BinaryType, got ${keyField.dataType}")
    require(valueField.dataType == org.apache.spark.sql.types.BinaryType,
      s"'value' column must be BinaryType, got ${valueField.dataType}")
  }

  private[producer] def chooseRangePartitions(df: DataFrame): Int = {
    chooseRangePartitionPlan(df).rangePartitions
  }

  private[producer] def chooseRangePartitionPlan(df: DataFrame): RangePartitionPlan = {
    val estimatedBytes = estimateInputBytes(df)
    val bySize = math.max(1L, math.ceil(estimatedBytes.toDouble / _targetRangePartitionBytes).toLong)
    val fanout = math.max(1L, math.ceil(bySize.toDouble / _numSlotGroups.toDouble).toLong)
    val totalPartitions = fanout * _numSlotGroups.toLong
    val chosenPartitions = math.min(totalPartitions, Int.MaxValue.toLong).toInt
    logger.info(
      s"BRR range partition plan: estimatedBytes=$estimatedBytes " +
        s"targetRangePartitionBytes=${_targetRangePartitionBytes} bySize=$bySize " +
        s"numSlotGroups=${_numSlotGroups} fanout=$fanout chosenPartitions=$chosenPartitions"
    )
    RangePartitionPlan(
      estimatedInputBytes = estimatedBytes,
      bySizePartitions = bySize,
      fanoutPerSlotGroup = fanout,
      rangePartitions = chosenPartitions
    )
  }

  private[producer] def estimateInputBytes(df: DataFrame): Long = {
    estimateFromPlanStats(df) match {
      case Some(bytes) =>
        logger.info(s"BRR input size estimate source=plan_stats bytes=$bytes")
        bytes
      case None =>
        estimateFromInputFiles(df) match {
          case Some(bytes) =>
            logger.info(s"BRR input size estimate source=input_files bytes=$bytes")
            bytes
          case None =>
            val bytes = estimateFromExistingPartitions()
            logger.info(s"BRR input size estimate source=partition_fallback bytes=$bytes")
            bytes
        }
    }
  }

  private def estimateFromInputFiles(df: DataFrame): Option[Long] = {
    val files = df.inputFiles.distinct
    if (files.isEmpty) {
      logger.info("BRR input file estimate unavailable: DataFrame reports no input files")
      None
    } else {
      try {
        val total =
          if (files.length <= MaxFilesForExactFileStats) {
            logger.info(
              s"BRR input file estimate mode=exact fileCount=${files.length} " +
                s"exactThreshold=$MaxFilesForExactFileStats"
            )
            estimateInputBytesExact(files)
          } else {
            val (sampledTotal, sampleCount) = estimateInputBytesSampled(files)
            logger.info(
              s"BRR input file estimate mode=sampled fileCount=${files.length} " +
                s"sampleCount=$sampleCount sampledThreshold=$MaxFilesForSampledFileStats"
            )
            sampledTotal
          }
        if (total > 0) Some(total) else None
      } catch {
        case NonFatal(e) =>
          logger.info(
            s"BRR input file estimate failed: ${e.getClass.getSimpleName}: ${Option(e.getMessage).getOrElse("")}"
          )
          None
      }
    }
  }

  private def estimateInputBytesExact(files: Array[String]): Long = {
    val groupedByParent = files.iterator
      .map(path => new Path(path))
      .toSeq
      .groupBy(path => Option(path.getParent).map(_.toString).getOrElse(""))

    groupedByParent.iterator.map { case (parentString, paths) =>
      if (parentString.nonEmpty) {
        val parentPath = new Path(parentString)
        val fs = parentPath.getFileSystem(spark.sparkContext.hadoopConfiguration)
        val listedLengths = fs.listStatus(parentPath).iterator
          .filter(_.isFile)
          .map(status => status.getPath.toString -> status.getLen)
          .toMap

        paths.iterator.map { childPath =>
          listedLengths.getOrElse(childPath.toString, fs.getFileStatus(childPath).getLen)
        }.sum
      } else {
        paths.iterator.map { childPath =>
          childPath.getFileSystem(spark.sparkContext.hadoopConfiguration)
            .getFileStatus(childPath)
            .getLen
        }.sum
      }
    }.sum
  }

  private def estimateInputBytesSampled(files: Array[String]): (Long, Int) = {
    val sampleCount = math.max(1, math.min(files.length, MaxFilesForSampledFileStats))
    val step = math.max(1, files.length / sampleCount)

    val sampledFiles = files.iterator.zipWithIndex
      .collect { case (path, index) if index % step == 0 => path }
      .take(sampleCount)
      .toArray

    val sampledBytes = estimateInputBytesExact(sampledFiles)
    val estimatedTotal = math.round(
      sampledBytes.toDouble * files.length.toDouble / sampledFiles.length.toDouble
    )
    (estimatedTotal, sampledFiles.length)
  }

  private def estimateFromPlanStats(df: DataFrame): Option[Long] = {
    val sizeInBytes = df.queryExecution.optimizedPlan.stats.sizeInBytes
    if (!sizeInBytes.isValidLong) {
      None
    } else {
      val size = sizeInBytes.longValue
      if (size > 0 && size < Long.MaxValue) Some(size) else None
    }
  }

  private def estimateFromExistingPartitions(): Long = {
    val defaultShufflePartitions = try {
      spark.conf.get("spark.sql.shuffle.partitions").toInt
    } catch {
      case NonFatal(_) => 200
    }

    // UC shared/standard access mode restricts RDD-facing APIs. Keep this fallback
    // purely SQL-config based so it stays compatible when plan/file stats are unavailable.
    val partitionCount = defaultShufflePartitions

    val estimatedBytes = math.max(partitionCount, _numSlotGroups).toLong * _targetRangePartitionBytes
    logger.info(
      s"BRR partition fallback details: partitionCount=$partitionCount " +
        s"defaultShufflePartitions=$defaultShufflePartitions targetRangePartitionBytes=${_targetRangePartitionBytes} " +
        s"estimatedBytes=$estimatedBytes"
    )
    estimatedBytes
  }
}

/**
 * Result of a write operation.
 *
 * @param manifestPath Path to the generated manifest file
 * @param fileCount Number of SST files generated
 * @param totalBytes Total bytes written across all SST files
 * @param slotGroupCount Number of slot groups
 * @param summaryText Log-ready diagnostics summary
 * @param slotGroupBreakdownText Log-ready per-slot-group breakdown
 * @param statsAndDiagnostics High-level write statistics and diagnostics
 * @param manifestInfo Structured manifest details for downstream consumers
 */
case class WriteResult(
    manifestPath: String,
    manifestCopyPath: Option[String] = None,
    fileCount: Int,
    totalBytes: Long,
    slotGroupCount: Int,
    summaryText: String = "",
    slotGroupBreakdownText: String = "",
    statsAndDiagnostics: WriteStatsDiagnostics = WriteStatsDiagnostics.empty,
    manifestInfo: ManifestWriteInfo = ManifestWriteInfo.empty
) {
  def toJson: String = WriteResult.toJson(this)
}

case class SlotGroupWriteStats(
    slotGroupId: Int,
    fileCount: Int,
    totalBytes: Long
)

case class FileSizeDiagnostics(
    targetSstSizeBytes: Long,
    undersizeThresholdBytes: Long,
    oversizeThresholdBytes: Long,
    undersizeCheckApplied: Boolean,
    undersizeFileCount: Int,
    oversizeFileCount: Int,
    undersizeSamplePaths: Seq[String],
    oversizeSamplePaths: Seq[String]
)

case class WriteStatsDiagnostics(
    estimatedInputBytes: Long,
    targetRangePartitionBytes: Long,
    rangePartitions: Int,
    bySizePartitions: Long,
    fanoutPerSlotGroup: Long,
    targetSstSizeBytes: Long,
    emptySlotGroupCount: Int,
    slotGroups: Seq[SlotGroupWriteStats],
    fileSize: FileSizeDiagnostics
)

case class ManifestWriteInfo(
    path: String,
    manifest: Manifest
)

object WriteResult {
  def toJson(result: WriteResult, extraFields: Map[String, Any] = Map.empty): String = {
    implicit val formats: Formats = Serialization.formats(NoTypeHints)
    var fields = Map[String, Any](
      "manifest_path" -> result.manifestPath,
      "file_count" -> result.fileCount,
      "total_bytes" -> result.totalBytes,
      "slot_group_count" -> result.slotGroupCount,
      "summary_text" -> result.summaryText,
      "slot_group_breakdown_text" -> result.slotGroupBreakdownText,
      "stats_and_diagnostics" -> result.statsAndDiagnostics,
      "manifest_info" -> result.manifestInfo
    )
    result.manifestCopyPath.foreach(path => fields += ("manifest_copy_path" -> path))
    fields ++= extraFields
    write(fields)
  }
}

object WriteStatsDiagnostics {
  val empty: WriteStatsDiagnostics = WriteStatsDiagnostics(
    estimatedInputBytes = 0L,
    targetRangePartitionBytes = 0L,
    rangePartitions = 0,
    bySizePartitions = 0L,
    fanoutPerSlotGroup = 0L,
    targetSstSizeBytes = 0L,
    emptySlotGroupCount = 0,
    slotGroups = Seq.empty,
    fileSize = FileSizeDiagnostics(
      targetSstSizeBytes = 0L,
      undersizeThresholdBytes = 0L,
      oversizeThresholdBytes = 0L,
      undersizeCheckApplied = false,
      undersizeFileCount = 0,
      oversizeFileCount = 0,
      undersizeSamplePaths = Seq.empty,
      oversizeSamplePaths = Seq.empty
    )
  )
}

object ManifestWriteInfo {
  val empty: ManifestWriteInfo = ManifestWriteInfo(
    path = "",
    manifest = Manifest(
      keyspace = "",
      version = "",
      num_slot_groups = 0,
      slot_groups = Seq.empty
    )
  )
}

object BrrWriter {

  /**
   * Warning for enabling per-value zstd compression together with block-level
   * compression: the block codec then recompresses zstd frames for no gain.
   */
  private[producer] def combinedCompressionWarning(compression: String, compressionDictBytes: Int): String = {
    val dictNote =
      if (compressionDictBytes > 0) " and dictionary training is ineffective on zstd frames"
      else ""
    s"compressValues is combined with block-level compression (compression=$compression" +
      (if (compressionDictBytes > 0) s", compressionDictBytes=$compressionDictBytes" else "") +
      s"): block-compressing already-compressed values wastes CPU$dictNote."
  }
  private val logger = LoggerFactory.getLogger(BrrWriter.getClass)

  /**
   * Create a new BrrWriter.
   *
   * @param spark SparkSession
   * @return BrrWriter instance
   */
  def apply(spark: SparkSession): BrrWriter = new BrrWriter(spark)

  private[producer] def computeSlotGroupId(keyspace: String, numSlotGroups: Int, key: Array[Byte]): Int = {
    val slot = HashSlot.hashSlot(HashSlot.routingKey(keyspace, key))
    HashSlot.slotToGroup(slot, numSlotGroups)
  }

  private[producer] def writePartitionStreamingWithComputedSlotGroup(
      rows: Iterator[Row],
      conf: WriterConfig,
      hadoopConf: Configuration,
      partitionId: Int
  ): Iterator[FileInfo] = {
    SstPartitionWriter.writeRowsBySlotGroup(
      rows = rows,
      config = conf,
      hadoopConf = hadoopConf,
      partitionId = partitionId,
      slotGroupSelector = key => computeSlotGroupId(conf.keyspace, conf.numSlotGroups, key)
    )
  }

  /**
   * Write one Spark partition in streaming fashion.
   *
   * Input rows must be sorted by (slot_group_id, key) and have schema:
   *   0 -> key (BinaryType), 1 -> value (BinaryType), 2 -> slot_group_id (Int)
   *
   * Rows with a null key or null value are skipped and counted; a single
   * warning is logged per partition if any were dropped.
   */
  private[producer] def writePartitionStreaming(
      rows: Iterator[Row],
      conf: WriterConfig,
      hadoopConf: Configuration
  ): Iterator[FileInfo] = {
    writePartitionStreaming(rows, conf, hadoopConf, partitionId = -1)
  }

  private[producer] def writePartitionStreaming(
      rows: Iterator[Row],
      conf: WriterConfig,
      hadoopConf: Configuration,
      partitionId: Int
  ): Iterator[FileInfo] = {
    var skippedNullCount = 0L
    val nonNullRows = rows.filter { row =>
      val keep = !row.isNullAt(0) && !row.isNullAt(1)
      if (!keep) skippedNullCount += 1
      keep
    }
    val bufferedRows = nonNullRows.buffered
    val results = scala.collection.mutable.ArrayBuffer.empty[FileInfo]
    var previousSlotGroupId = -1

    def toKvRow(row: Row): Row = {
      Row(row.getAs[Array[Byte]](0), row.getAs[Array[Byte]](1))
    }

    def rowsForSlotGroup(slotGroupId: Int): Iterator[Row] = new Iterator[Row] {
      override def hasNext: Boolean = {
        bufferedRows.hasNext && bufferedRows.head.getInt(2) == slotGroupId
      }

      override def next(): Row = {
        if (!hasNext) throw new NoSuchElementException("No more slot group rows")
        toKvRow(bufferedRows.next())
      }
    }

    // One compressor per partition (task), shared across every slot group it
    // writes; null when value compression is off.
    val valueCompressor = ValueCompressor.create(conf)
    try {
      while (bufferedRows.hasNext) {
        val slotGroupId = bufferedRows.head.getInt(2)
        if (slotGroupId < previousSlotGroupId) {
          throw new IllegalArgumentException(
            s"Rows for a partition must be grouped by slot_group_id; encountered slot group $slotGroupId after slot group $previousSlotGroupId."
          )
        }
        previousSlotGroupId = slotGroupId
        results ++= SstPartitionWriter.write(
          rowsForSlotGroup(slotGroupId),
          slotGroupId,
          conf,
          hadoopConf,
          partitionId,
          valueCompressor
        )
      }
    } finally {
      if (valueCompressor != null) valueCompressor.finish(logger, partitionId)
    }

    if (skippedNullCount > 0) {
      logger.warn(
        s"Skipped $skippedNullCount rows with null key or value (partition $partitionId)."
      )
    }

    results.iterator
  }

  /**
   * Clean up orphaned SST files from a failed write operation.
   *
   * If a write operation fails after uploading some SST files but before
   * completing the manifest, the output directory may contain orphaned files.
   * This method deletes the entire output directory if no manifest.json exists.
   *
   * This is a best-effort cleanup - callers should ensure idempotency in their
   * retry logic.
   *
   * @param spark SparkSession
   * @param outputPath The output path that may contain orphaned files
   */
  def cleanup(spark: SparkSession, outputPath: String): Unit = {
    val fs = FileSystem.get(new URI(outputPath), spark.sparkContext.hadoopConfiguration)
    val outputDir = new Path(outputPath)

    // Check if any manifest file (*.json) exists in the output directory
    // Manifests are now named {keyspace}.json instead of manifest.json
    val hasManifest = if (fs.exists(outputDir) && fs.isDirectory(outputDir)) {
      val files = fs.listStatus(outputDir)
      files.exists(f => f.getPath.getName.endsWith(".json"))
    } else {
      false
    }

    if (fs.exists(outputDir) && !hasManifest) {
      fs.delete(outputDir, true)
    }
  }
}
