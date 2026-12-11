package com.brr.producer

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.sources.{BaseRelation, CreatableRelationProvider, DataSourceRegister}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.{DataFrame, SQLContext, SaveMode, SparkSession}
import org.slf4j.LoggerFactory

import java.net.URI

class SortedSlicesDefaultSource extends CreatableRelationProvider with DataSourceRegister {
  private val logger = LoggerFactory.getLogger(classOf[SortedSlicesDefaultSource])

  private val supportedOptions = Set(
    "path",
    "inputslices",
    "keyspace",
    "version",
    "resultview",
    "numslotgroups",
    "targetsstsize",
    "compression",
    "blockalign",
    "bloombitsperkey",
    "maxkeysize",
    "maxvaluesize",
    "manifestcopypath",
    "compressiondictbytes",
    "dicttrainbytes",
    "zstdtrainbytes",
    "dictbufferbytes",
    "compressvalues"
  )

  override def shortName(): String = "brr.from_sorted_slices"

  override def createRelation(
      sqlContext: SQLContext,
      mode: SaveMode,
      parameters: Map[String, String],
      data: DataFrame
  ): BaseRelation = {
    if (mode == SaveMode.Append) {
      throw new UnsupportedOperationException(
        "brr.from_sorted_slices datasource does not support append mode; use overwrite or errorifexists."
      )
    }

    val options = DataSourceOptionUtils.normalize(parameters)
    DataSourceOptionUtils.validateSupportedOptions(options, supportedOptions)
    logger.info(
      s"BRR sorted-slice datasource options: mode=$mode " +
        s"rawOptions={${DataSourceOptionUtils.formatOptions(parameters)}} " +
        s"normalizedOptions={${DataSourceOptionUtils.formatOptions(options)}}"
    )

    val outputPath = DataSourceOptionUtils.requiredOption(options, "path")
    val inputSlicesJson = DataSourceOptionUtils.requiredOption(options, "inputslices")
    val keyspace = DataSourceOptionUtils.requiredOption(options, "keyspace")
    val version = DataSourceOptionUtils.requiredOption(options, "version")
    val resultView = DataSourceOptionUtils.optionalString(options, "resultview")
    val spark = data.sparkSession

    if (mode == SaveMode.Ignore && DataSourceOptionUtils.outputPathExists(spark, outputPath)) {
      return BrrSortedSlicesWriteRelation(sqlContext, data.schema)
    }

    val inputSlices = SortedSliceExport.parseInputSlices(inputSlicesJson)
    val config = buildWriterConfig(options, keyspace, version, outputPath)
    val planned = SortedSliceExport.plan(spark, inputSlices, config)
    prepareOutputPath(spark, outputPath, mode == SaveMode.Overwrite)
    val result = SortedSliceExport.write(
      spark = spark,
      planned = planned,
      config = config,
      manifestCopyPath = DataSourceOptionUtils.optionalString(options, "manifestcopypath")
    )
    resultView.foreach(view => publishResultView(spark, view, result.toJson))
    BrrSortedSlicesWriteRelation(sqlContext, data.schema)
  }

  private def buildWriterConfig(
      options: Map[String, String],
      keyspace: String,
      version: String,
      outputPath: String
  ): WriterConfig = {
    val numSlotGroups = DataSourceOptionUtils.optionalInt(options, "numslotgroups").getOrElse(64)
    HashSlot.requireValidSlotGroupCount(numSlotGroups)
    val targetSstSize =
      DataSourceOptionUtils.optionalLong(options, "targetsstsize").getOrElse(1024L * 1024 * 1024)
    val maxKeySize =
      DataSourceOptionUtils.optionalInt(options, "maxkeysize").getOrElse(1024 * 1024)
    val maxValueSize =
      DataSourceOptionUtils.optionalInt(options, "maxvaluesize").getOrElse(5 * 1024 * 1024)
    val compression = DataSourceOptionUtils
      .optionalString(options, "compression")
      .map(_.toLowerCase(java.util.Locale.ROOT))
      .getOrElse("none")
    val compressionDictBytes =
      DataSourceOptionUtils.optionalInt(options, "compressiondictbytes").getOrElse(0)
    val dictTrainBytes =
      DataSourceOptionUtils.optionalInt(options, "dicttrainbytes", "zstdtrainbytes").getOrElse(0)
    val dictBufferBytes =
      DataSourceOptionUtils
        .optionalLong(options, "dictbufferbytes")
        .getOrElse(WriterConfig.DefaultDictBufferCacheBytes)
    val blockAlign =
      DataSourceOptionUtils.optionalBoolean(options, "blockalign").getOrElse(false)
    val bloomBitsPerKey =
      DataSourceOptionUtils.optionalInt(options, "bloombitsperkey").getOrElse(10)
    val compressValues =
      DataSourceOptionUtils.optionalBoolean(options, "compressvalues").getOrElse(false)

    val validCompression = Set("none", "snappy", "zlib", "lz4", "lz4hc", "zstd")
    require(
      validCompression.contains(compression),
      s"compression must be one of: ${validCompression.mkString(", ")}"
    )
    if (dictTrainBytes > 0 && compressionDictBytes == 0) {
      throw new IllegalArgumentException(
        "Option 'dictTrainBytes' requires option 'compressionDictBytes'."
      )
    }
    val resolvedCompression =
      if (compressionDictBytes > 0 && compression == "none") "zstd"
      else compression
    if (compressionDictBytes > 0) {
      val dictCompatible = Set("zstd", "lz4", "lz4hc")
      require(
        dictCompatible.contains(resolvedCompression),
        s"Dictionary compression is only supported with zstd, lz4, lz4hc; got $resolvedCompression"
      )
    }
    // RocksDB rejects block_align combined with compression at table-build
    // time; fail here with a clear message instead.
    if (blockAlign) {
      require(
        resolvedCompression == "none",
        s"blockAlign requires compression 'none'; got $resolvedCompression"
      )
    }
    require(targetSstSize > 0, "targetSstSize must be positive")
    require(maxKeySize > 0, "maxKeySize must be positive")
    require(maxValueSize > 0, "maxValueSize must be positive")
    require(dictBufferBytes >= 0, "dictBufferBytes must not be negative")

    if (compressValues && resolvedCompression != "none") {
      logger.warn(BrrWriter.combinedCompressionWarning(resolvedCompression, compressionDictBytes))
    }

    WriterConfig(
      keyspace = keyspace,
      version = version,
      outputPath = outputPath,
      targetSstSize = targetSstSize,
      numSlotGroups = numSlotGroups,
      compression = resolvedCompression,
      maxKeySize = maxKeySize,
      maxValueSize = maxValueSize,
      compressionDictBytes = compressionDictBytes,
      dictTrainBytes = dictTrainBytes,
      dictBufferCacheBytes = dictBufferBytes,
      blockAlign = blockAlign,
      bloomBitsPerKey = bloomBitsPerKey,
      compressValues = compressValues
    )
  }

  private def prepareOutputPath(
      spark: SparkSession,
      outputPath: String,
      overwrite: Boolean
  ): Unit = {
    val fs = FileSystem.get(new URI(outputPath), spark.sparkContext.hadoopConfiguration)
    val outputDir = new Path(outputPath)

    if (fs.exists(outputDir)) {
      if (overwrite) {
        fs.delete(outputDir, true)
      } else {
        throw new IllegalArgumentException(
          s"Output path already exists: $outputPath. Use overwrite mode to replace."
        )
      }
    }
  }

  private def publishResultView(
      spark: SparkSession,
      viewName: String,
      payloadJson: String
  ): Unit = {
    val normalized = viewName.trim
    require(normalized.nonEmpty, "Option 'resultView' must not be empty.")
    require(
      normalized.matches("[A-Za-z_][A-Za-z0-9_]*"),
      s"Option 'resultView' must be a valid Spark temp view name, got '$normalized'."
    )

    import spark.implicits._
    val resultDf = spark.read.json(spark.createDataset(Seq(payloadJson)))
    resultDf.createOrReplaceTempView(normalized)
  }
}

private case class BrrSortedSlicesWriteRelation(
    override val sqlContext: SQLContext,
    override val schema: StructType
) extends BaseRelation
