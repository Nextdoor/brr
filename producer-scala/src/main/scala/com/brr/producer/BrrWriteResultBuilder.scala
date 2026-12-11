package com.brr.producer

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.SparkSession
import org.json4s.{Formats, NoTypeHints}
import org.json4s.jackson.Serialization
import org.slf4j.LoggerFactory

import java.net.URI
import java.util.concurrent.{Callable, Executors}
import scala.util.control.NonFatal

private[producer] object BrrWriteResultBuilder {
  private val logger = LoggerFactory.getLogger(BrrWriteResultBuilder.getClass)

  private val VerifyParallelism = 16
  private val VerifyReadAttempts = 3
  private val VerifyMismatchSamples = 5

  def buildAndWrite(
      spark: SparkSession,
      config: WriterConfig,
      fileInfos: Seq[FileInfo],
      estimatedInputBytes: Long,
      targetRangePartitionBytes: Long,
      rangePartitions: Int,
      bySizePartitions: Long,
      fanoutPerSlotGroup: Long,
      manifestCopyPath: Option[String]
  ): WriteResult = {
    val totalBytesWritten = fileInfos.iterator.map(_.sizeBytes).sum

    val filesBySlotGroup = fileInfos.groupBy(_.slotGroupId)
    val slotGroupStats = (0 until config.numSlotGroups).map { slotGroupId =>
      val groupFiles = filesBySlotGroup.getOrElse(slotGroupId, Seq.empty)
      val fileCount = groupFiles.size
      val groupBytes = groupFiles.iterator.map(_.sizeBytes).sum
      SlotGroupWriteStats(
        slotGroupId = slotGroupId,
        fileCount = fileCount,
        totalBytes = groupBytes
      )
    }
    val distribution = slotGroupStats.map { group =>
      s"${group.slotGroupId}:${group.fileCount} files/${group.totalBytes} bytes"
    }.mkString(", ")
    logger.info(s"BRR write slot group file distribution: [$distribution]")

    val maxSamplesPerGroup = 5
    val oversizeThreshold = config.targetSstSize * 2L
    val undersizeThreshold = math.max(1L, config.targetSstSize / 4L)
    val shouldCheckUndersize = totalBytesWritten >= config.targetSstSize
    val oversizeFiles = fileInfos.filter(_.sizeBytes > oversizeThreshold)
    val undersizeFiles =
      if (shouldCheckUndersize) {
        fileInfos.filter(info => info.sizeBytes > 0 && info.sizeBytes < undersizeThreshold)
      } else {
        Seq.empty
      }
    val oversizeSample = oversizeFiles
      .sortBy(_.sizeBytes)(Ordering.Long.reverse)
      .take(maxSamplesPerGroup)
    val undersizeSample = undersizeFiles
      .sortBy(_.sizeBytes)
      .take(maxSamplesPerGroup)

    if (oversizeFiles.nonEmpty || undersizeFiles.nonEmpty) {
      val oversizeSampleLog = oversizeSample
        .map(info => s"slotGroup=${info.slotGroupId} bytes=${info.sizeBytes} path=${info.path}")
        .mkString(" | ")
      val undersizeSampleLog = undersizeSample
        .map(info => s"slotGroup=${info.slotGroupId} bytes=${info.sizeBytes} path=${info.path}")
        .mkString(" | ")

      logger.warn(
        s"BRR file size outliers detected: targetSstSize=${config.targetSstSize} " +
          s"totalBytes=$totalBytesWritten " +
          s"undersizeThreshold(<${undersizeThreshold})=${undersizeFiles.size}/${fileInfos.size} " +
          s"oversizeThreshold(>${oversizeThreshold})=${oversizeFiles.size}/${fileInfos.size} " +
          s"undersizeSamples=[${if (undersizeSampleLog.nonEmpty) undersizeSampleLog else "none"}] " +
          s"oversizeSamples=[${if (oversizeSampleLog.nonEmpty) oversizeSampleLog else "none"}]"
      )
    }

    verifyPublishedFiles(
      spark.sparkContext.hadoopConfiguration,
      config.outputPath,
      config.keyspace,
      config.version,
      fileInfos
    )

    val manifestBuilder = ManifestBuilder(config.keyspace, config.numSlotGroups, config.version)
    manifestBuilder.addFiles(fileInfos)
    val manifest = manifestBuilder.buildManifest()
    implicit val formats: Formats = Serialization.formats(NoTypeHints)
    val manifestJson = Serialization.write(manifest)

    val manifestPath = new Path(s"${config.outputPath}/${config.keyspace}.json")
    val manifestFs = FileSystem.get(new URI(config.outputPath), spark.sparkContext.hadoopConfiguration)
    val manifestBytes = manifestJson.getBytes("UTF-8")
    val out = manifestFs.create(manifestPath, true)
    try {
      out.write(manifestBytes)
    } finally {
      out.close()
    }

    manifestCopyPath.foreach { copyPath =>
      val copyDest = new Path(s"$copyPath/${config.keyspace}.json")
      val copyFs = FileSystem.get(new URI(copyPath), spark.sparkContext.hadoopConfiguration)
      logger.info(s"BRR copying manifest to $copyDest")
      val copyOut = copyFs.create(copyDest, true)
      try {
        copyOut.write(manifestBytes)
      } finally {
        copyOut.close()
      }
    }

    val statsAndDiagnostics = WriteStatsDiagnostics(
      estimatedInputBytes = estimatedInputBytes,
      targetRangePartitionBytes = targetRangePartitionBytes,
      rangePartitions = rangePartitions,
      bySizePartitions = bySizePartitions,
      fanoutPerSlotGroup = fanoutPerSlotGroup,
      targetSstSizeBytes = config.targetSstSize,
      emptySlotGroupCount = slotGroupStats.count(_.fileCount == 0),
      slotGroups = slotGroupStats,
      fileSize = FileSizeDiagnostics(
        targetSstSizeBytes = config.targetSstSize,
        undersizeThresholdBytes = undersizeThreshold,
        oversizeThresholdBytes = oversizeThreshold,
        undersizeCheckApplied = shouldCheckUndersize,
        undersizeFileCount = undersizeFiles.size,
        oversizeFileCount = oversizeFiles.size,
        undersizeSamplePaths = undersizeSample.map(_.path),
        oversizeSamplePaths = oversizeSample.map(_.path)
      )
    )
    val nonEmptySlotGroupBytes = slotGroupStats.iterator.map(_.totalBytes).filter(_ > 0).toSeq
    val slotGroupByteSkewRatio =
      if (nonEmptySlotGroupBytes.size <= 1) 1.0
      else nonEmptySlotGroupBytes.max.toDouble / nonEmptySlotGroupBytes.min.toDouble
    val nonEmptyFileBytes = fileInfos.iterator.map(_.sizeBytes).filter(_ > 0).toSeq
    val fileByteSkewRatio =
      if (nonEmptyFileBytes.size <= 1) 1.0
      else nonEmptyFileBytes.max.toDouble / nonEmptyFileBytes.min.toDouble
    val summaryText =
      s"files=${fileInfos.size} totalBytes=$totalBytesWritten slotGroups=${config.numSlotGroups} " +
        s"emptySlotGroups=${statsAndDiagnostics.emptySlotGroupCount} " +
        f"fileByteSkew=${fileByteSkewRatio}%.2fx " +
        f"slotGroupByteSkew=${slotGroupByteSkewRatio}%.2fx " +
        s"undersizeFiles=${undersizeFiles.size} oversizeFiles=${oversizeFiles.size}"

    WriteResult(
      manifestPath = manifestPath.toString,
      manifestCopyPath = manifestCopyPath.map(path => s"$path/${config.keyspace}.json"),
      fileCount = fileInfos.size,
      totalBytes = totalBytesWritten,
      slotGroupCount = config.numSlotGroups,
      summaryText = summaryText,
      slotGroupBreakdownText = distribution,
      statsAndDiagnostics = statsAndDiagnostics,
      manifestInfo = ManifestWriteInfo(
        path = manifestPath.toString,
        manifest = manifest
      )
    )
  }

  /**
   * Refuse to publish a manifest that describes bytes no longer at the destination.
   *
   * A second task attempt can replace an object after its digest was recorded, and Spark
   * discards that attempt's result — so neither the collected records nor the object count
   * shows it. Re-reading storage is the only thing that does.
   */
  private[producer] def verifyPublishedFiles(
      hadoopConf: Configuration,
      outputPath: String,
      keyspace: String,
      version: String,
      fileInfos: Seq[FileInfo]
  ): Unit = {
    if (fileInfos.isEmpty) {
      return
    }

    val fs = FileSystem.get(new URI(outputPath), hadoopConf)
    val outputRoot = new Path(outputPath)
    val normalizedRoot = FileUtils.normalizePath(outputRoot)
    val pool = Executors.newFixedThreadPool(math.min(VerifyParallelism, fileInfos.size))
    val failures =
      try {
        val pending = fileInfos.map { info =>
          pool.submit(new Callable[Option[String]] {
            override def call(): Option[String] =
              try {
                describeIfMismatched(info, fs, outputRoot, normalizedRoot)
              } catch {
                case NonFatal(error) =>
                  Some(s"slotGroup=${info.slotGroupId} path=${info.path} unreadable: $error")
              }
          })
        }.toList
        pending.flatMap(_.get())
      } finally {
        pool.shutdownNow()
      }

    if (failures.nonEmpty) {
      throw new IllegalStateException(
        s"BRR refusing to publish keyspace=$keyspace version=$version: ${failures.size} of " +
          s"${fileInfos.size} files no longer match what was written. " +
          s"Samples: ${failures.take(VerifyMismatchSamples).mkString(" | ")}"
      )
    }
    logger.info(s"BRR verified ${fileInfos.size} published files against their recorded digests")
  }

  private def describeIfMismatched(
      info: FileInfo,
      fs: FileSystem,
      outputRoot: Path,
      normalizedRoot: String
  ): Option[String] = {
    // FileInfo.path is scheme-normalized (s3a -> s3), so re-root it on the path actually written to.
    val relative = info.path.stripPrefix(normalizedRoot).stripPrefix("/")
    val stored = sha256WithRetry(new Path(outputRoot, relative), fs)
    val recorded = info.checksum.stripPrefix("sha256:")
    if (stored.sha256 == recorded && stored.sizeBytes == info.sizeBytes) {
      None
    } else {
      Some(
        s"slotGroup=${info.slotGroupId} path=${info.path} " +
          s"recorded=sha256:$recorded/${info.sizeBytes}b " +
          s"stored=sha256:${stored.sha256}/${stored.sizeBytes}b"
      )
    }
  }

  private def sha256WithRetry(
      path: Path,
      fs: FileSystem,
      attempt: Int = 1
  ): FileUtils.PublishedFile =
    try {
      FileUtils.sha256AndSizeOf(path, fs)
    } catch {
      case NonFatal(error) if attempt < VerifyReadAttempts =>
        logger.warn(s"BRR verify could not read $path on attempt $attempt; retrying", error)
        sha256WithRetry(path, fs, attempt + 1)
    }
}
