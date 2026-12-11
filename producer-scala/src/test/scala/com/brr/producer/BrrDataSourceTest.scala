package com.brr.producer

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.nio.file.{Files, Path}
import java.util.Locale

class BrrDataSourceTest extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private var spark: SparkSession = _
  private var tempDir: Path = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .appName("BrrDataSourceTest")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .getOrCreate()

    tempDir = Files.createTempDirectory("brr-datasource-test")
  }

  override def afterAll(): Unit = {
    if (spark != null) {
      spark.stop()
    }
    if (tempDir != null) {
      deleteRecursively(tempDir.toFile)
    }
  }

  test("writes using brr datasource short name") {
    val outputPath = tempDir.resolve("short-name").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8")),
      ("key2".getBytes("UTF-8"), "value2".getBytes("UTF-8"))
    ))

    df.write
      .format("brr")
      .option("keyspace", "users")
      .option("version", "v1")
      .option("numSlotGroups", "2")
      .save(outputPath)

    val manifestPath = s"$outputPath/users.json"
    val manifestFile = new File(manifestPath)
    manifestFile.exists() shouldBe true
    val manifest = scala.io.Source.fromFile(manifestFile).mkString
    manifest should include("\"keyspace\":\"users\"")
    manifest should include("\"version\":\"v1\"")
  }

  test("supports kebab-case num-slot-groups option") {
    val outputPath = tempDir.resolve("kebab-num-slot-groups").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8")),
      ("key2".getBytes("UTF-8"), "value2".getBytes("UTF-8"))
    ))

    df.write
      .format("brr")
      .option("keyspace", "users")
      .option("version", "v1")
      .option("num-slot-groups", "2")
      .save(outputPath)

    val manifest = scala.io.Source.fromFile(new File(s"$outputPath/users.json")).mkString
    manifest should include("\"num_slot_groups\":2")
    manifest should include("\"slot_groups\"")
  }

  test("rejects legacy shard count aliases") {
    val outputPath = tempDir.resolve("rejects-shard-aliases").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8")),
      ("key2".getBytes("UTF-8"), "value2".getBytes("UTF-8"))
    ))

    Seq("shards", "numShards", "num_shards").foreach { legacyKey =>
      val ex = intercept[Exception] {
        df.write
          .format("brr")
          .option("keyspace", "users")
          .option("version", "v1")
          .option(legacyKey, "4")
          .save(outputPath)
      }

      val canonicalKey = legacyKey.toLowerCase(Locale.ROOT).replace("_", "").replace("-", "")
      ex.getMessage should include("Unknown option")
      ex.getMessage should include(canonicalKey)
    }
  }

  test("accepts dictBufferBytes option and writes successfully") {
    val outputPath = tempDir.resolve("dict-buffer-bytes-option").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8")),
      ("key2".getBytes("UTF-8"), "value2".getBytes("UTF-8"))
    ))

    df.write
      .format("brr")
      .option("keyspace", "users")
      .option("version", "v1")
      .option("compression", "lz4")
      .option("compressionDictBytes", "65536")
      .option("dictBufferBytes", (4 * 1024 * 1024).toString)
      .save(outputPath)

    val manifest = scala.io.Source.fromFile(new File(s"$outputPath/users.json")).mkString
    manifest should include("\"version\":\"v1\"")
  }

  test("blockAlign option produces block-aligned SSTs") {
    val outputPath = tempDir.resolve("block-align-option").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8")),
      ("key2".getBytes("UTF-8"), "value2".getBytes("UTF-8"))
    ))

    df.write
      .format("brr")
      .option("keyspace", "users")
      .option("version", "v1")
      .option("numSlotGroups", "2")
      .option("blockAlign", "true")
      .save(outputPath)

    // block_align disables index-value delta encoding, so a zero here proves
    // the option reached RocksDB (default-format files report 1).
    val sstFiles = listSstFiles(new File(outputPath))
    sstFiles should not be empty
    sstFiles.foreach { sst =>
      withClue(s"file='${sst.getPath}'") {
        indexValueIsDeltaEncoded(sst.getPath) shouldBe 0L
      }
    }
  }

  test("bloomBitsPerKey=0 omits the filter policy from generated SSTs") {
    val outputPath = tempDir.resolve("bloom-filter-off-option").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8")),
      ("key2".getBytes("UTF-8"), "value2".getBytes("UTF-8"))
    ))

    df.write
      .format("brr")
      .option("keyspace", "users")
      .option("version", "v1")
      .option("numSlotGroups", "2")
      .option("bloomBitsPerKey", "0")
      .save(outputPath)

    val sstFiles = listSstFiles(new File(outputPath))
    sstFiles should not be empty
    sstFiles.foreach { sst =>
      withClue(s"file='${sst.getPath}'") {
        filterPolicyName(sst.getPath) shouldBe empty
      }
    }
  }

  test("a custom positive bloomBitsPerKey still installs a filter policy") {
    val outputPath = tempDir.resolve("bloom-filter-custom-bits").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8")),
      ("key2".getBytes("UTF-8"), "value2".getBytes("UTF-8"))
    ))

    df.write
      .format("brr")
      .option("keyspace", "users")
      .option("version", "v1")
      .option("numSlotGroups", "2")
      .option("bloomBitsPerKey", "5")
      .save(outputPath)

    val sstFiles = listSstFiles(new File(outputPath))
    sstFiles should not be empty
    sstFiles.foreach { sst =>
      withClue(s"file='${sst.getPath}'") {
        filterPolicyName(sst.getPath) shouldBe "bloomfilter"
      }
    }
  }

  test("bloom filter policy is set by default") {
    val outputPath = tempDir.resolve("bloom-filter-default").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8")),
      ("key2".getBytes("UTF-8"), "value2".getBytes("UTF-8"))
    ))

    df.write
      .format("brr")
      .option("keyspace", "users")
      .option("version", "v1")
      .option("numSlotGroups", "2")
      .save(outputPath)

    val sstFiles = listSstFiles(new File(outputPath))
    sstFiles should not be empty
    sstFiles.foreach { sst =>
      withClue(s"file='${sst.getPath}'") {
        // RocksDB records the policy's compatibility name ("bloomfilter"),
        // not the BuiltinBloomFilter metaindex block name.
        filterPolicyName(sst.getPath) shouldBe "bloomfilter"
      }
    }
  }

  test("rejects blockAlign combined with compression") {
    val outputPath = tempDir.resolve("block-align-compressed").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8"))
    ))

    val ex = intercept[Exception] {
      df.write
        .format("brr")
        .option("keyspace", "users")
        .option("version", "v1")
        .option("blockAlign", "true")
        .option("compression", "zstd")
        .save(outputPath)
    }

    ex.getMessage should include("blockAlign requires compression 'none'")
  }

  test("rejects non-boolean blockAlign value") {
    val outputPath = tempDir.resolve("block-align-bad-value").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8"))
    ))

    val ex = intercept[Exception] {
      df.write
        .format("brr")
        .option("keyspace", "users")
        .option("version", "v1")
        .option("blockAlign", "yes")
        .save(outputPath)
    }

    ex.getMessage should include("must be a boolean")
  }

  test("rejects conflicting num-slot-groups spellings") {
    val outputPath = tempDir.resolve("conflicting-slot-group-options").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8"))
    ))

    val ex = intercept[Exception] {
      df.write
        .format("brr")
        .option("keyspace", "users")
        .option("version", "v1")
        .option("numSlotGroups", "2")
        .option("num-slot-groups", "4")
        .save(outputPath)
    }

    ex.getMessage should include("Conflicting values for options")
  }

  test("overwrite mode replaces existing output") {
    val outputPath = tempDir.resolve("overwrite").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8"))
    ))

    df.write
      .format("brr")
      .option("keyspace", "users")
      .option("version", "v1")
      .save(outputPath)

    df.write
      .mode("overwrite")
      .format("brr")
      .option("keyspace", "users")
      .option("version", "v2")
      .save(outputPath)

    val manifest = scala.io.Source.fromFile(new File(s"$outputPath/users.json")).mkString
    manifest should include("\"version\":\"v2\"")
  }

  test("ignore mode skips write when output already exists") {
    val outputPath = tempDir.resolve("ignore").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8"))
    ))

    df.write
      .format("brr")
      .option("keyspace", "users")
      .option("version", "v1")
      .save(outputPath)

    df.write
      .mode("ignore")
      .format("brr")
      .option("keyspace", "users")
      .option("version", "v2")
      .save(outputPath)

    val manifest = scala.io.Source.fromFile(new File(s"$outputPath/users.json")).mkString
    manifest should include("\"version\":\"v1\"")
    manifest should not include "\"version\":\"v2\""
  }

  test("append mode is not supported") {
    val outputPath = tempDir.resolve("append").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8"))
    ))

    val ex = intercept[Exception] {
      df.write
        .mode("append")
        .format("brr")
        .option("keyspace", "users")
        .option("version", "v1")
        .save(outputPath)
    }

    ex.getMessage should include("does not support append mode")
  }

  test("publishes write result as temp view for PySpark-native consumption") {
    val outputPath = tempDir.resolve("python-result-view").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8")),
      ("key2".getBytes("UTF-8"), "value2".getBytes("UTF-8"))
    ))

    df.write
      .format("brr")
      .option("keyspace", "users")
      .option("version", "v1")
      .option("numSlotGroups", "2")
      .option("resultView", "brr_write_result")
      .save(outputPath)

    val resultDf = spark.table("brr_write_result")
    resultDf.count() shouldBe 1L
    resultDf.columns should contain("manifest_path")
    resultDf.columns should contain("summary_text")
    resultDf.columns should contain("slot_group_breakdown_text")
    resultDf.columns should contain("stats_and_diagnostics")
    resultDf.columns should contain("manifest_info")
  }

  test("requires keyspace and version options") {
    val outputPath = tempDir.resolve("missing-options").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8"))
    ))

    val missingKeyspace = intercept[Exception] {
      df.write
        .format("brr")
        .option("version", "v1")
        .save(outputPath)
    }
    missingKeyspace.getMessage should include("Missing required option 'keyspace'")

    val missingVersion = intercept[Exception] {
      df.write
        .format("brr")
        .option("keyspace", "users")
        .save(outputPath)
    }
    missingVersion.getMessage should include("Missing required option 'version'")
  }

  test("manifestCopyPath option copies manifest to target directory") {
    val outputPath = tempDir.resolve("manifest-copy-ds").toString
    val copyDir = tempDir.resolve("manifest-copy-ds-dest").toString
    val df = createTestDf(Seq(
      ("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8"))
    ))

    df.write
      .format("brr")
      .option("keyspace", "copytarget")
      .option("version", "v1")
      .option("manifestCopyPath", copyDir)
      .save(outputPath)

    val originalManifest = scala.io.Source.fromFile(new File(s"$outputPath/copytarget.json")).mkString
    val copiedManifest = scala.io.Source.fromFile(new File(s"$copyDir/copytarget.json")).mkString
    copiedManifest shouldBe originalManifest
  }

  test("sorted-slice datasource short name is discoverable and parses inputSlices") {
    val outputPath = tempDir.resolve("sorted-slice-provider").toString
    val df = createTestDf(Seq(
      ("unused".getBytes("UTF-8"), "unused".getBytes("UTF-8"))
    ))
    val inputSlices =
      """{
        |  "sourceType": "unknown",
        |  "sourceTable": "catalog.schema.keyspace_slices",
        |  "slices": [
        |    {"partitionValues": {"region": "us-east", "version": "20260607"}}
        |  ]
        |}""".stripMargin

    val ex = intercept[Exception] {
      df.write
        .format("brr.from_sorted_slices")
        .option("inputSlices", inputSlices)
        .option("keyspace", "users")
        .option("version", "v1")
        .save(outputPath)
    }

    ex.getMessage should include("Unsupported inputSlices.sourceType")
  }

  test("sorted-slice datasource rejects blockAlign combined with compression") {
    val outputPath = tempDir.resolve("sorted-slice-block-align-compressed").toString
    val df = createTestDf(Seq(
      ("unused".getBytes("UTF-8"), "unused".getBytes("UTF-8"))
    ))
    val inputSlices =
      """{
        |  "sourceType": "deltaTable",
        |  "sourceTable": "catalog.schema.keyspace_slices",
        |  "slices": [
        |    {"partitionValues": {"region": "us-east", "version": "20260607"}}
        |  ]
        |}""".stripMargin

    // Writer-config validation runs before slice planning, so the conflict
    // surfaces without the source table ever being opened.
    val ex = intercept[Exception] {
      df.write
        .format("brr.from_sorted_slices")
        .option("inputSlices", inputSlices)
        .option("keyspace", "users")
        .option("version", "v1")
        .option("blockAlign", "true")
        .option("compression", "lz4")
        .save(outputPath)
    }

    ex.getMessage should include("blockAlign requires compression 'none'")
  }

  test("sorted-slice overwrite validates input before deleting existing output path") {
    val outputDir = tempDir.resolve("sorted-slice-overwrite-preserves-existing")
    Files.createDirectories(outputDir)
    val marker = outputDir.resolve("marker")
    Files.write(marker, "keep".getBytes("UTF-8"))

    val df = createTestDf(Seq(
      ("unused".getBytes("UTF-8"), "unused".getBytes("UTF-8"))
    ))
    val inputSlices =
      """{
        |  "sourceType": "unknown",
        |  "sourceTable": "catalog.schema.keyspace_slices",
        |  "slices": [
        |    {"partitionValues": {"region": "us-east", "version": "20260607"}}
        |  ]
        |}""".stripMargin

    val ex = intercept[Exception] {
      df.write
        .format("brr.from_sorted_slices")
        .option("inputSlices", inputSlices)
        .option("keyspace", "users")
        .option("version", "v1")
        .mode("overwrite")
        .save(outputDir.toString)
    }

    ex.getMessage should include("Unsupported inputSlices.sourceType")
    Files.exists(marker) shouldBe true
    scala.io.Source.fromFile(marker.toFile).mkString shouldBe "keep"
  }

  test("compressValues option compresses large values into zstd frames end to end") {
    val outputPath = tempDir.resolve("compress-values-option").toString
    val large = ("""{"user_id":12345,"score":0.5}""" * 100).getBytes("UTF-8")
    val small = "tiny".getBytes("UTF-8")
    val df = createTestDf(Seq(
      ("large".getBytes("UTF-8"), large),
      ("small".getBytes("UTF-8"), small)
    ))

    df.write
      .format("brr")
      .option("keyspace", "users")
      .option("version", "v1")
      .option("numSlotGroups", "1")
      .option("compressValues", "true")
      .save(outputPath)

    val stored = listSstFiles(new File(outputPath)).flatMap(sst => readSstEntries(sst.getPath)).toMap
    stored.keySet shouldBe Set("large", "small")
    // What a valkey client sees: a standalone zstd frame it sniffs by magic ...
    stored("large").take(4) shouldBe ValueCompressor.ZstdMagic
    com.github.luben.zstd.Zstd.decompress(stored("large"), large.length) shouldBe large
    // ... and small values untouched.
    stored("small") shouldBe small
  }

  test("compressValues defaults to off") {
    val outputPath = tempDir.resolve("compress-values-default-off").toString
    val large = ("""{"user_id":12345,"score":0.5}""" * 100).getBytes("UTF-8")
    val df = createTestDf(Seq(("large".getBytes("UTF-8"), large)))

    df.write
      .format("brr")
      .option("keyspace", "users")
      .option("version", "v1")
      .option("numSlotGroups", "1")
      .save(outputPath)

    val stored = listSstFiles(new File(outputPath)).flatMap(sst => readSstEntries(sst.getPath)).toMap
    stored("large") shouldBe large
  }

  test("rejects non-boolean compressValues value") {
    val outputPath = tempDir.resolve("compress-values-non-boolean").toString
    val df = createTestDf(Seq(("key1".getBytes("UTF-8"), "value1".getBytes("UTF-8"))))

    val ex = intercept[Exception] {
      df.write
        .format("brr")
        .option("keyspace", "users")
        .option("version", "v1")
        .option("compressValues", "yes")
        .save(outputPath)
    }

    ex.getMessage should include("must be a boolean")
  }

  test("sorted-slice datasource accepts compressValues") {
    val outputPath = tempDir.resolve("sorted-slice-compress-values").toString
    val df = createTestDf(Seq(("unused".getBytes("UTF-8"), "unused".getBytes("UTF-8"))))
    val inputSlices =
      """{
        |  "sourceType": "unknown",
        |  "sourceTable": "catalog.schema.keyspace_slices",
        |  "slices": [
        |    {"partitionValues": {"region": "us-east", "version": "20260607"}}
        |  ]
        |}""".stripMargin

    // Option validation runs before inputSlices parsing: reaching the
    // sourceType error proves compressValues was accepted as a known option.
    val ex = intercept[Exception] {
      df.write
        .format("brr.from_sorted_slices")
        .option("inputSlices", inputSlices)
        .option("keyspace", "users")
        .option("version", "v1")
        .option("compressValues", "true")
        .save(outputPath)
    }

    ex.getMessage should include("Unsupported inputSlices.sourceType")
    ex.getMessage should not include("Unknown option")
  }

  private def readSstEntries(path: String): Seq[(String, Array[Byte])] = {
    val options = new org.rocksdb.Options()
    val readOptions = new org.rocksdb.ReadOptions()
    val reader = new org.rocksdb.SstFileReader(options)
    var iterator: org.rocksdb.SstFileReaderIterator = null
    val entries = scala.collection.mutable.ArrayBuffer.empty[(String, Array[Byte])]
    try {
      reader.open(path)
      iterator = reader.newIterator(readOptions)
      iterator.seekToFirst()
      while (iterator.isValid) {
        entries += ((new String(iterator.key(), "UTF-8"), iterator.value()))
        iterator.next()
      }
      iterator.status()
      entries.toSeq
    } finally {
      if (iterator != null) iterator.close()
      reader.close()
      readOptions.close()
      options.close()
    }
  }

  private def createTestDf(data: Seq[(Array[Byte], Array[Byte])]): DataFrame = {
    import org.apache.spark.sql.types._

    val schema = StructType(Seq(
      StructField("key", BinaryType, nullable = false),
      StructField("value", BinaryType, nullable = false)
    ))

    val rows = data.map { case (k, v) => org.apache.spark.sql.Row(k, v) }
    spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
  }

  private def listSstFiles(dir: File): Seq[File] = {
    val children = Option(dir.listFiles()).map(_.toSeq).getOrElse(Seq.empty)
    children.flatMap {
      case d if d.isDirectory => listSstFiles(d)
      case f if f.getName.endsWith(".sst") => Seq(f)
      case _ => Seq.empty
    }
  }

  private def indexValueIsDeltaEncoded(path: String): Long = {
    org.rocksdb.RocksDB.loadLibrary()
    val options = new org.rocksdb.Options()
    val reader = new org.rocksdb.SstFileReader(options)
    try {
      reader.open(path)
      reader.getTableProperties.getIndexValueIsDeltaEncoded
    } finally {
      reader.close()
      options.close()
    }
  }

  /** Table-property filter policy name; empty when no filter block was written. */
  private def filterPolicyName(path: String): String = {
    org.rocksdb.RocksDB.loadLibrary()
    val options = new org.rocksdb.Options()
    val reader = new org.rocksdb.SstFileReader(options)
    try {
      reader.open(path)
      Option(reader.getTableProperties.getFilterPolicyName).getOrElse("")
    } finally {
      reader.close()
      options.close()
    }
  }

  private def deleteRecursively(file: File): Unit = {
    if (file.isDirectory) {
      file.listFiles().foreach(deleteRecursively)
    }
    file.delete()
  }
}
