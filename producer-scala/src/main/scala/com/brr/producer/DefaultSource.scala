package com.brr.producer

import org.apache.spark.sql.sources.{BaseRelation, CreatableRelationProvider, DataSourceRegister}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.{DataFrame, SQLContext, SaveMode, SparkSession}
import org.slf4j.LoggerFactory

import com.brr.producer.DataSourceOptionUtils._

class DefaultSource extends CreatableRelationProvider with DataSourceRegister {
  private val logger = LoggerFactory.getLogger(classOf[DefaultSource])
  private val supportedOptions = Set(
    "path",
    "keyspace",
    "version",
    "resultview",
    "numslotgroups",
    "targetsstsize",
    "targetrangepartitionbytes",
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

  override def shortName(): String = "brr"

  override def createRelation(
      sqlContext: SQLContext,
      mode: SaveMode,
      parameters: Map[String, String],
      data: DataFrame
  ): BaseRelation = {
    if (mode == SaveMode.Append) {
      throw new UnsupportedOperationException(
        "brr datasource does not support append mode; use overwrite or errorifexists."
      )
    }

    val options = normalize(parameters)
    validateSupportedOptions(options, supportedOptions)
    logger.info(
      s"BRR datasource options: mode=$mode rawOptions={${formatOptions(parameters)}} " +
        s"normalizedOptions={${formatOptions(options)}}"
    )
    val outputPath = requiredOption(options, "path")
    val keyspace = requiredOption(options, "keyspace")
    val version = requiredOption(options, "version")
    val resultView = optionalString(options, "resultview")
    val spark = data.sparkSession

    if (mode == SaveMode.Ignore && outputPathExists(spark, outputPath)) {
      return BrrWriteRelation(sqlContext, data.schema)
    }

    val writer = BrrWriter(spark)
      .keyspace(keyspace)
      .version(version)
      .overwrite(mode == SaveMode.Overwrite)

    optionalInt(options, "numslotgroups")
      .foreach(value => writer.numSlotGroups(value))
    optionalLong(options, "targetsstsize")
      .foreach(value => writer.targetSstSize(value))
    optionalLong(options, "targetrangepartitionbytes")
      .foreach(value => writer.targetRangePartitionBytes(value))
    optionalString(options, "compression")
      .foreach(value => writer.compression(value))
    optionalBoolean(options, "blockalign")
      .foreach(value => writer.blockAlign(value))
    optionalInt(options, "bloombitsperkey")
      .foreach(value => writer.bloomBitsPerKey(value))
    optionalInt(options, "maxkeysize")
      .foreach(value => writer.maxKeySize(value))
    optionalInt(options, "maxvaluesize")
      .foreach(value => writer.maxValueSize(value))
    optionalString(options, "manifestcopypath")
      .foreach(value => writer.manifestCopyPath(value))
    optionalBoolean(options, "compressvalues")
      .foreach(value => writer.compressValues(value))

    val compressionDictBytes = optionalInt(options, "compressiondictbytes")
    val dictTrainBytes = optionalInt(options, "dicttrainbytes", "zstdtrainbytes")

    if (dictTrainBytes.isDefined && compressionDictBytes.isEmpty) {
      throw new IllegalArgumentException(
        "Option 'dictTrainBytes' requires option 'compressionDictBytes'."
      )
    }
    compressionDictBytes.foreach(dictBytes =>
      writer.dictionaryCompression(dictBytes, dictTrainBytes.getOrElse(0))
    )

    optionalLong(options, "dictbufferbytes")
      .foreach(value => writer.dictBufferCacheBytes(value))

    val result = writer.write(data, outputPath)
    resultView.foreach(view => publishResultView(spark, view, result.toJson))
    BrrWriteRelation(sqlContext, data.schema)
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

private case class BrrWriteRelation(override val sqlContext: SQLContext, override val schema: StructType)
    extends BaseRelation
