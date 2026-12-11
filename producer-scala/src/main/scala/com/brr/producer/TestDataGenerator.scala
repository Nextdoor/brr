package com.brr.producer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * Example usage of BrrWriter: generates simple key-value test data and writes
 * it as SST files via BrrWriter.
 *
 * Usage:
 *   spark-submit --class com.brr.producer.TestDataGenerator brr-producer-assembly.jar \
 *     --keyspace users --version v1 --num-slot-groups 3 --num-keys 1000 \
 *     --output s3a://bucket/data
 */
object TestDataGenerator {

  case class Config(
      keyspace: String = "default",
      version: String = "v1",
      numSlotGroups: Int = 1,
      numKeys: Int = 1000,
      output: String = "",
      overwrite: Boolean = false
  )

  def main(args: Array[String]): Unit = {
    val config = parseArgs(args)

    if (config.output.isEmpty) {
      System.err.println("Error: --output is required")
      System.exit(1)
    }

    val spark = SparkSession.builder()
      .appName(s"BrrTestDataGenerator-${config.keyspace}-${config.version}")
      .getOrCreate()

    try {
      run(spark, config)
    } finally {
      spark.stop()
    }
  }

  def run(spark: SparkSession, config: Config): Unit = {
    import spark.implicits._

    println(s"Generating ${config.numKeys} keys for keyspace '${config.keyspace}' version '${config.version}'")
    println(s"Output: ${config.output}")
    println(s"Slot groups: ${config.numSlotGroups}")

    // Generate simple key-value pairs: key="key{id}", value="value{id}"
    val df = spark.range(0, config.numKeys)
      .withColumn("key_str", concat(lit("key"), $"id"))
      .withColumn("value_str", concat(lit("value"), $"id"))
      .select(
        $"key_str".cast("binary").as("key"),
        $"value_str".cast("binary").as("value")
      )

    val writer = BrrWriter(spark)
      .keyspace(config.keyspace)
      .version(config.version)
      .numSlotGroups(config.numSlotGroups)
      .overwrite(config.overwrite)

    val result = writer.write(df, config.output)

    println(s"Write complete:")
    println(s"  Manifest: ${result.manifestPath}")
    println(s"  Files: ${result.fileCount}")
    println(s"  Total bytes: ${result.totalBytes}")
  }

  private def parseArgs(args: Array[String]): Config = {
    var config = Config()
    var i = 0
    while (i < args.length) {
      args(i) match {
        case "--keyspace" =>
          i += 1
          config = config.copy(keyspace = args(i))
        case "--version" =>
          i += 1
          config = config.copy(version = args(i))
        case "--num-slot-groups" =>
          i += 1
          config = config.copy(numSlotGroups = args(i).toInt)
        case "--num-keys" =>
          i += 1
          config = config.copy(numKeys = args(i).toInt)
        case "--output" =>
          i += 1
          config = config.copy(output = args(i))
        case "--overwrite" =>
          config = config.copy(overwrite = true)
        case other =>
          System.err.println(s"Unknown argument: $other")
          System.exit(1)
      }
      i += 1
    }
    config
  }
}
