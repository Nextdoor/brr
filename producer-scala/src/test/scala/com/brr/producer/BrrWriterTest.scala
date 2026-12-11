package com.brr.producer

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.nio.file.{Files, Path}

class BrrWriterTest extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private var spark: SparkSession = _
  private var tempDir: Path = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .appName("BrrWriterTest")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .getOrCreate()

    tempDir = Files.createTempDirectory("brr-test")
  }

  override def afterAll(): Unit = {
    if (spark != null) {
      spark.stop()
    }
    // Clean up temp directory
    if (tempDir != null) {
      deleteRecursively(tempDir.toFile)
    }
  }

  private def deleteRecursively(file: File): Unit = {
    if (file.isDirectory) {
      file.listFiles().foreach(deleteRecursively)
    }
    file.delete()
  }

  // ==========================================================================
  // Builder validation tests
  // ==========================================================================

  test("requires keyspace") {
    val writer = BrrWriter(spark).version("v1").numSlotGroups(1)
    val df = createTestDf(Seq(("key1".getBytes, "value1".getBytes)))

    an[IllegalArgumentException] should be thrownBy {
      writer.write(df, tempDir.toString + "/test1")
    }
  }

  test("requires version") {
    val writer = BrrWriter(spark).keyspace("test").numSlotGroups(1)
    val df = createTestDf(Seq(("key1".getBytes, "value1".getBytes)))

    an[IllegalArgumentException] should be thrownBy {
      writer.write(df, tempDir.toString + "/test2")
    }
  }

  test("validates numSlotGroups range and power-of-2") {
    an[IllegalArgumentException] should be thrownBy {
      BrrWriter(spark).numSlotGroups(0)
    }
    an[IllegalArgumentException] should be thrownBy {
      BrrWriter(spark).numSlotGroups(16385)
    }
    // Must be a power of 2
    an[IllegalArgumentException] should be thrownBy {
      BrrWriter(spark).numSlotGroups(3)
    }
    an[IllegalArgumentException] should be thrownBy {
      BrrWriter(spark).numSlotGroups(100)
    }
    // Valid power-of-2 values should work
    BrrWriter(spark).numSlotGroups(1)
    BrrWriter(spark).numSlotGroups(64)
    BrrWriter(spark).numSlotGroups(16384)
  }

  test("validates compression algorithm") {
    // Valid algorithms should work
    BrrWriter(spark).compression("none")
    BrrWriter(spark).compression("snappy")
    BrrWriter(spark).compression("zlib")
    BrrWriter(spark).compression("lz4")
    BrrWriter(spark).compression("lz4hc")
    BrrWriter(spark).compression("zstd")
    BrrWriter(spark).compression("LZ4") // case insensitive

    // Invalid algorithm should throw
    an[IllegalArgumentException] should be thrownBy {
      BrrWriter(spark).compression("invalid")
    }
  }

  test("blockAlign requires uncompressed SSTs") {
    val df = createTestDf(Seq(("key1".getBytes, "value1".getBytes)))

    // blockAlign with explicit compression fails at write time, before any
    // output is created.
    val ex = intercept[IllegalArgumentException] {
      BrrWriter(spark)
        .keyspace("test")
        .version("v1")
        .numSlotGroups(1)
        .compression("zstd")
        .blockAlign(true)
        .write(df, tempDir.toString + "/block-align-compressed")
    }
    ex.getMessage should include("blockAlign requires compression 'none'")

    // Dictionary compression resolves to a real compression algorithm, so it
    // conflicts as well.
    val dictEx = intercept[IllegalArgumentException] {
      BrrWriter(spark)
        .keyspace("test")
        .version("v1")
        .numSlotGroups(1)
        .dictionaryCompression(maxDictBytes = 16384, maxTrainBytes = 0)
        .blockAlign(true)
        .write(df, tempDir.toString + "/block-align-dict")
    }
    dictEx.getMessage should include("blockAlign requires compression 'none'")
  }

  test("blockAlign with default compression writes successfully") {
    val data = (0 until 100).map { i =>
      (s"key$i".getBytes("UTF-8"), s"value$i".getBytes("UTF-8"))
    }
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/block-align-write"

    val result = BrrWriter(spark)
      .keyspace("aligned")
      .version("v1")
      .numSlotGroups(1)
      .blockAlign(true)
      .write(df, outputPath)

    result.fileCount should be >= 1
    result.totalBytes should be > 0L
  }

  test("validates DataFrame schema") {
    val badDf = spark.createDataFrame(
      spark.sparkContext.parallelize(Seq(
        org.apache.spark.sql.Row("key1", "value1")
      )),
      org.apache.spark.sql.types.StructType(Seq(
        org.apache.spark.sql.types.StructField("key", org.apache.spark.sql.types.StringType),
        org.apache.spark.sql.types.StructField("value", org.apache.spark.sql.types.StringType)
      ))
    )

    val writer = BrrWriter(spark)
      .keyspace("test")
      .version("v1")
      .numSlotGroups(1)

    an[IllegalArgumentException] should be thrownBy {
      writer.write(badDf, tempDir.toString + "/test3")
    }
  }

  // ==========================================================================
  // Write tests
  // ==========================================================================

  test("writes single shard successfully") {
    val data = (0 until 100).map { i =>
      (s"key$i".getBytes("UTF-8"), s"value$i".getBytes("UTF-8"))
    }
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/single-shard"

    val result = BrrWriter(spark)
      .keyspace("users")
      .version("v20240115")
      .numSlotGroups(1)
      .write(df, outputPath)

    result.slotGroupCount shouldBe 1
    result.fileCount should be >= 1
    result.totalBytes should be > 0L
    result.manifestPath should include("users.json")

    // Verify manifest exists
    val manifestFile = new java.io.File(result.manifestPath)
    manifestFile.exists() shouldBe true

    // Verify manifest content
    val manifestContent = scala.io.Source.fromFile(manifestFile).mkString
    manifestContent should include("\"keyspace\":\"users\"")
    manifestContent should include("\"version\":\"v20240115\"")
  }

  test("writes multiple shards") {
    val data = (0 until 1000).map { i =>
      (s"key$i".getBytes("UTF-8"), s"value$i".getBytes("UTF-8"))
    }
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/multi-shard"

    val result = BrrWriter(spark)
      .keyspace("products")
      .version("v1")
      .numSlotGroups(4)
      .write(df, outputPath)

    result.slotGroupCount shouldBe 4
    result.fileCount should be >= 1

    // Verify slot groups exist in manifest
    val manifestContent = scala.io.Source.fromFile(result.manifestPath).mkString
    manifestContent should include("\"num_slot_groups\":4")
    manifestContent should include("\"slot_groups\"")
    manifestContent should include("00000_04095")
    manifestContent should include("04096_08191")
    manifestContent should include("08192_12287")
    manifestContent should include("12288_16383")
  }

  test("handles empty DataFrame") {
    val df = createTestDf(Seq.empty)
    val outputPath = tempDir.toString + "/empty"

    val result = BrrWriter(spark)
      .keyspace("empty")
      .version("v1")
      .numSlotGroups(1)
      .write(df, outputPath)

    result.fileCount shouldBe 0
    result.totalBytes shouldBe 0L
  }

  test("produces one SST per slot group") {
    val random = new java.util.Random(42)
    val data = (0 until 50000).map { i =>
      val value = new Array[Byte](200)
      random.nextBytes(value)
      (s"key$i".getBytes("UTF-8"), value)
    }
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/one-per-group"

    val result = BrrWriter(spark)
      .keyspace("onepergroup")
      .version("v1")
      .numSlotGroups(4)
      .write(df, outputPath)

    result.fileCount shouldBe 4
  }

  test("keys are routed to correct shard") {
    // Use hash tags to ensure specific routing
    val data = Seq(
      ("{shard0}:a".getBytes, "v1".getBytes),
      ("{shard0}:b".getBytes, "v2".getBytes),
      ("{shard1}:a".getBytes, "v3".getBytes),
      ("{shard1}:b".getBytes, "v4".getBytes)
    )
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/routing"

    val result = BrrWriter(spark)
      .keyspace("routing")
      .version("v1")
      .numSlotGroups(2)
      .write(df, outputPath)

    result.slotGroupCount shouldBe 2

    // Keys with same hash tag should be in same slot group
    val slot0a = HashSlot.hashSlot("routing:{shard0}:a".getBytes)
    val slot0b = HashSlot.hashSlot("routing:{shard0}:b".getBytes)
    slot0a shouldBe slot0b
  }

  test("computeSlotGroupId matches hash-slot mapping") {
    val key = "{customer42}:profile".getBytes("UTF-8")
    val expectedGroup = HashSlot.slotToGroup(
      HashSlot.hashSlot(HashSlot.routingKey("users", key)),
      4
    )

    BrrWriter.computeSlotGroupId("users", 4, key) shouldBe expectedGroup
  }

  test("write plan does not contain ScalaUDF nodes (Unity Catalog compatibility)") {
    // ScalaUDF plan nodes are rejected by Unity Catalog shared compute.
    // This test ensures the write path only uses typed Dataset operations
    // (serialized closures) instead of registered UDFs.
    val data = Seq(("key1".getBytes, "value1".getBytes))
    val df = createTestDf(data)

    val writer = BrrWriter(spark)
      .keyspace("uc-test")
      .version("v1")
      .numSlotGroups(2)

    // Build the same pipeline the writer uses, minus the foreachPartition action,
    // so we can inspect the plan without executing it.
    import org.apache.spark.sql.Encoders
    import org.apache.spark.sql.functions.col

    val keyspace = "uc-test"
    val numSlotGroups = 2
    implicit val enc: org.apache.spark.sql.Encoder[(Array[Byte], Array[Byte], Int)] =
      Encoders.tuple(Encoders.BINARY, Encoders.BINARY, Encoders.scalaInt)

    val planned = df
      .select(col("key"), col("value"))
      .as[(Array[Byte], Array[Byte])](Encoders.tuple(Encoders.BINARY, Encoders.BINARY))
      .map { case (key, value) =>
        val sg = if (key == null) -1
                 else BrrWriter.computeSlotGroupId(keyspace, numSlotGroups, key)
        (key, value, sg)
      }
      .toDF("key", "value", "_slot_group_id")

    val plan = planned.queryExecution.analyzed.treeString
    plan should not include "ScalaUDF"
  }

  test("FileInfo accumulator payload round-trips") {
    val original = FileInfo(
      slotGroupId = 1,
      path = "s3://bucket/path:with:colon/part0.sst",
      checksum = "sha256:abcdef123456",
      sizeBytes = 42L
    )

    val payload = FileInfo.toAccumulatorValue(original)
    FileInfo.fromAccumulatorValue(payload) shouldBe original
  }

  test("FileInfo accumulator payload validates shape") {
    val ex = intercept[IllegalArgumentException] {
      FileInfo.fromAccumulatorValue("bad-payload")
    }
    ex.getMessage should include("expected 4 parts")
  }

  // ==========================================================================
  // Manifest format tests
  // ==========================================================================

  test("manifest has correct structure") {
    val data = Seq(
      ("key1".getBytes, "value1".getBytes),
      ("key2".getBytes, "value2".getBytes)
    )
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/manifest-test"

    val result = BrrWriter(spark)
      .keyspace("test")
      .version("v1")
      .numSlotGroups(2)
      .write(df, outputPath)

    val manifestContent = scala.io.Source.fromFile(result.manifestPath).mkString
    import org.json4s._
    import org.json4s.jackson.JsonMethods._
    implicit val formats: Formats = DefaultFormats

    val json = parse(manifestContent)

    // Check top-level structure
    (json \ "keyspace").extract[String] shouldBe "test"
    (json \ "version").extract[String] shouldBe "v1"
    (json \ "num_slot_groups").extract[Int] shouldBe 2
    val slotGroups = (json \ "slot_groups").extract[List[JValue]]
    slotGroups should have size 2

    // Check slot group structure
    for (groupData <- slotGroups) {
      (groupData \ "start_slot").extract[Int] should be >= 0
      (groupData \ "end_slot").extract[Int] should be <= 16383
      (groupData \ "base").extract[List[JValue]] // base is an array of files
    }
  }

  test("manifest includes checksums") {
    val data = Seq(("key1".getBytes, "value1".getBytes))
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/checksum-test"

    val result = BrrWriter(spark)
      .keyspace("checksum")
      .version("v1")
      .numSlotGroups(1)
      .write(df, outputPath)

    val manifestContent = scala.io.Source.fromFile(result.manifestPath).mkString

    // Checksums should be SHA256 format
    manifestContent should include("sha256:")
  }

  // ==========================================================================
  // Edge case tests
  // ==========================================================================

  test("fails if output directory exists") {
    val data = Seq(("key1".getBytes, "value1".getBytes))
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/exists-test"

    // First write should succeed
    BrrWriter(spark)
      .keyspace("test")
      .version("v1")
      .numSlotGroups(1)
      .write(df, outputPath)

    // Second write without overwrite should fail
    val ex = intercept[IllegalArgumentException] {
      BrrWriter(spark)
        .keyspace("test")
        .version("v2")
        .numSlotGroups(1)
        .write(df, outputPath)
    }
    ex.getMessage should include("already exists")
    ex.getMessage should include("overwrite(true)")
  }

  test("overwrite flag allows replacing existing directory") {
    val data = Seq(("key1".getBytes, "value1".getBytes))
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/overwrite-test"

    // First write
    BrrWriter(spark)
      .keyspace("test")
      .version("v1")
      .numSlotGroups(1)
      .write(df, outputPath)

    // Second write with overwrite should succeed
    val result = BrrWriter(spark)
      .keyspace("test")
      .version("v2")
      .numSlotGroups(1)
      .overwrite(true)
      .write(df, outputPath)

    result.manifestPath should include("test.json")

    // Verify new version is in manifest
    val manifestContent = scala.io.Source.fromFile(result.manifestPath).mkString
    manifestContent should include("\"version\":\"v2\"")
  }

  test("writeFromSortedSlices overwrite validates input before deleting existing output path") {
    val outputDir = tempDir.resolve("sorted-slice-writer-overwrite-preserves-existing")
    Files.createDirectories(outputDir)
    val marker = outputDir.resolve("marker")
    Files.write(marker, "keep".getBytes("UTF-8"))

    val ex = intercept[IllegalArgumentException] {
      BrrWriter(spark)
        .keyspace("test")
        .version("v1")
        .overwrite(true)
        .writeFromSortedSlices(
          table = "/not/a/delta/table",
          slices = Seq(DeltaSlice(Map("region" -> "us-east"))),
          outputPath = outputDir.toString
        )
    }

    ex.getMessage should include("must be a Delta table identifier")
    Files.exists(marker) shouldBe true
    scala.io.Source.fromFile(marker.toFile).mkString shouldBe "keep"
  }

  test("writeFromSortedSlices applies sorted-slice input validation before planning") {
    val ex = intercept[IllegalArgumentException] {
      BrrWriter(spark)
        .keyspace("test")
        .version("v1")
        .writeFromSortedSlices(
          table = "catalog.schema.keyspace_slices",
          slices = Seq(DeltaSlice(Map.empty)),
          outputPath = tempDir.resolve("sorted-slice-writer-empty-selector").toString
        )
    }

    ex.getMessage should include("inputSlices.slices[0].partitionValues must not be empty")
  }

  test("fails on duplicate keys") {
    // Create data with duplicate keys (same key appears twice)
    val data = Seq(
      ("dup-key".getBytes, "value1".getBytes),
      ("dup-key".getBytes, "value2".getBytes)
    )
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/dup-keys-test"

    val ex = intercept[Exception] {
      BrrWriter(spark)
        .keyspace("test")
        .version("v1")
        .numSlotGroups(1)
        .write(df, outputPath)
    }
    // The exception could be wrapped in SparkException
    ex.getMessage should (include("Duplicate") or include("out-of-order") or include("Keys must be added"))
  }

  test("skips rows with null key and writes the rest") {
    val dfMixed = createTestDfNullable(Seq(
      (null, "value1".getBytes),
      ("key2".getBytes, "value2".getBytes)
    ))
    val outputPath = tempDir.toString + "/null-key-test"

    val result = BrrWriter(spark)
      .keyspace("test")
      .version("v1")
      .numSlotGroups(1)
      .write(dfMixed, outputPath)

    result.fileCount shouldBe 1
    result.totalBytes should be > 0L
  }

  test("skips rows with null value and writes the rest") {
    val dfMixed = createTestDfNullable(Seq(
      ("key1".getBytes, null),
      ("key2".getBytes, "value2".getBytes)
    ))
    val outputPath = tempDir.toString + "/null-value-test"

    val result = BrrWriter(spark)
      .keyspace("test")
      .version("v1")
      .numSlotGroups(1)
      .write(dfMixed, outputPath)

    result.fileCount shouldBe 1
    result.totalBytes should be > 0L
  }

  test("produces no SST files when every row has a null key or value") {
    val dfAllNull = createTestDfNullable(Seq(
      (null, "value1".getBytes),
      ("key2".getBytes, null)
    ))
    val outputPath = tempDir.toString + "/all-null-test"

    val result = BrrWriter(spark)
      .keyspace("test")
      .version("v1")
      .numSlotGroups(1)
      .write(dfAllNull, outputPath)

    result.fileCount shouldBe 0
    result.totalBytes shouldBe 0L
  }

  test("cleanup removes orphaned files without manifest") {
    val outputPath = tempDir.toString + "/cleanup-test"
    val outputDir = new java.io.File(outputPath)
    outputDir.mkdirs()

    // Create some orphaned files (no manifest)
    val groupDir = new java.io.File(outputPath + "/00000_16383")
    groupDir.mkdirs()
    val sstFile = new java.io.File(groupDir, "part0.sst")
    sstFile.createNewFile()

    // Verify files exist before cleanup
    outputDir.exists() shouldBe true
    sstFile.exists() shouldBe true

    // Run cleanup
    BrrWriter.cleanup(spark, outputPath)

    // Verify directory was removed
    outputDir.exists() shouldBe false
  }

  test("cleanup preserves directory with manifest") {
    val data = Seq(("key1".getBytes, "value1".getBytes))
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/cleanup-preserve-test"

    // Write data (creates manifest as {keyspace}.json)
    BrrWriter(spark)
      .keyspace("test")
      .version("v1")
      .numSlotGroups(1)
      .write(df, outputPath)

    val outputDir = new java.io.File(outputPath)
    val manifestFile = new java.io.File(outputPath + "/test.json")

    // Verify manifest exists
    manifestFile.exists() shouldBe true

    // Run cleanup - should NOT delete
    BrrWriter.cleanup(spark, outputPath)

    // Verify directory still exists
    outputDir.exists() shouldBe true
    manifestFile.exists() shouldBe true
  }

  test("fails on oversized key") {
    val largeKey = new Array[Byte](10000) // 10 KB
    java.util.Arrays.fill(largeKey, 'a'.toByte)
    val data = Seq((largeKey, "value".getBytes))
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/large-key-test"

    val ex = intercept[Exception] {
      BrrWriter(spark)
        .keyspace("test")
        .version("v1")
        .numSlotGroups(1)
        .maxKeySize(8 * 1024) // tighter than the 1 MiB default
        .write(df, outputPath)
    }
    ex.getMessage should include("Key size")
  }

  test("fails on oversized value") {
    // Use a smaller custom limit to avoid memory issues in tests
    val largeValue = new Array[Byte](2000) // 2KB
    java.util.Arrays.fill(largeValue, 'x'.toByte)
    val data = Seq(("key".getBytes, largeValue))
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/large-value-test"

    val ex = intercept[Exception] {
      BrrWriter(spark)
        .keyspace("test")
        .version("v1")
        .numSlotGroups(1)
        .maxValueSize(1000) // Set limit to 1KB
        .write(df, outputPath)
    }
    // The diagnostic identifies the violation and the offending key so the
    // record can be located in the source dataset.
    ex.getMessage should include("Value size")
    ex.getMessage should include("valueSize=2000")
    ex.getMessage should include("utf8='key'")
  }

  test("default maxValueSize allows values larger than the legacy 1 MiB default") {
    val value = new Array[Byte](2 * 1024 * 1024) // 2 MiB, above the old 1 MiB default
    java.util.Arrays.fill(value, 'v'.toByte)
    val data = Seq(("k".getBytes, value))
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/default-value-size-test"

    // No maxValueSize override: relies on the 5 MiB default.
    val result = BrrWriter(spark)
      .keyspace("test")
      .version("v1")
      .numSlotGroups(1)
      .write(df, outputPath)

    result.fileCount should be >= 1
  }

  test("custom size limits allow larger keys") {
    val largeKey = new Array[Byte](10000) // 10KB
    java.util.Arrays.fill(largeKey, 'k'.toByte)
    val data = Seq((largeKey, "value".getBytes))
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/custom-key-limit-test"

    // Should succeed with higher limit
    val result = BrrWriter(spark)
      .keyspace("test")
      .version("v1")
      .numSlotGroups(1)
      .maxKeySize(20000) // 20KB limit
      .write(df, outputPath)

    result.fileCount should be >= 1
  }

  test("validates maxKeySize is positive") {
    an[IllegalArgumentException] should be thrownBy {
      BrrWriter(spark).maxKeySize(0)
    }
    an[IllegalArgumentException] should be thrownBy {
      BrrWriter(spark).maxKeySize(-1)
    }
  }

  test("validates maxValueSize is positive") {
    an[IllegalArgumentException] should be thrownBy {
      BrrWriter(spark).maxValueSize(0)
    }
    an[IllegalArgumentException] should be thrownBy {
      BrrWriter(spark).maxValueSize(-1)
    }
  }

  test("validates targetRangePartitionBytes is positive") {
    an[IllegalArgumentException] should be thrownBy {
      BrrWriter(spark).targetRangePartitionBytes(0)
    }
    an[IllegalArgumentException] should be thrownBy {
      BrrWriter(spark).targetRangePartitionBytes(-1)
    }
  }

  test("targetRangePartitionBytes overrides default range partition target") {
    val data = (0 until 5000).map { i =>
      val value = new Array[Byte](256)
      java.util.Arrays.fill(value, (i % 256).toByte)
      (s"key$i".getBytes("UTF-8"), value)
    }
    val sourcePath = tempDir.resolve("range-partition-source").toString
    createTestDf(data).write.mode("overwrite").parquet(sourcePath)
    val sourceDf = spark.read.parquet(sourcePath)

    val defaultPartitions = BrrWriter(spark)
      .keyspace("hint")
      .version("v1")
      .numSlotGroups(4)
      .chooseRangePartitions(sourceDf)

    val smallTargetPartitions = BrrWriter(spark)
      .keyspace("hint")
      .version("v1")
      .numSlotGroups(4)
      .targetRangePartitionBytes(1024L)
      .chooseRangePartitions(sourceDf)

    smallTargetPartitions should be > defaultPartitions
  }

  test("manifestCopyPath copies manifest to specified path") {
    val data = Seq(("key1".getBytes, "value1".getBytes))
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/manifest-copy-test"
    val copyDir = tempDir.toString + "/manifest-copy-dest"

    val result = BrrWriter(spark)
      .keyspace("copytest")
      .version("v1")
      .numSlotGroups(1)
      .manifestCopyPath(copyDir)
      .write(df, outputPath)

    result.manifestCopyPath shouldBe Some(s"$copyDir/copytest.json")

    // Verify the copy exists and has the same content as the original
    val originalContent = scala.io.Source.fromFile(result.manifestPath).mkString
    val copiedFile = new java.io.File(s"$copyDir/copytest.json")
    copiedFile.exists() shouldBe true
    val copiedContent = scala.io.Source.fromFile(copiedFile).mkString
    copiedContent shouldBe originalContent
  }

  test("validates manifestCopyPath is not empty") {
    an[IllegalArgumentException] should be thrownBy {
      BrrWriter(spark).manifestCopyPath("")
    }
    an[IllegalArgumentException] should be thrownBy {
      BrrWriter(spark).manifestCopyPath(null)
    }
  }

  test("WriteResult without manifestCopyPath omits field from JSON") {
    val data = Seq(("key1".getBytes, "value1".getBytes))
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/no-copy-json-test"

    val result = BrrWriter(spark)
      .keyspace("nocopy")
      .version("v1")
      .numSlotGroups(1)
      .write(df, outputPath)

    result.manifestCopyPath shouldBe None
    result.toJson should not include "manifest_copy_path"
  }

  test("WriteResult with manifestCopyPath includes field in JSON") {
    val data = Seq(("key1".getBytes, "value1".getBytes))
    val df = createTestDf(data)
    val outputPath = tempDir.toString + "/copy-json-test"
    val copyDir = tempDir.toString + "/copy-json-dest"

    val result = BrrWriter(spark)
      .keyspace("copyjson")
      .version("v1")
      .numSlotGroups(1)
      .manifestCopyPath(copyDir)
      .write(df, outputPath)

    result.toJson should include("manifest_copy_path")
    result.toJson should include(s"$copyDir/copyjson.json")
  }

  // ==========================================================================
  // Helper methods
  // ==========================================================================

  private def createTestDf(data: Seq[(Array[Byte], Array[Byte])]): DataFrame = {
    import org.apache.spark.sql.types._

    val schema = StructType(Seq(
      StructField("key", BinaryType, nullable = false),
      StructField("value", BinaryType, nullable = false)
    ))

    val rows = data.map { case (k, v) => org.apache.spark.sql.Row(k, v) }
    spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
  }

  private def createTestDfNullable(data: Seq[(Array[Byte], Array[Byte])]): DataFrame = {
    import org.apache.spark.sql.types._

    val schema = StructType(Seq(
      StructField("key", BinaryType, nullable = true),
      StructField("value", BinaryType, nullable = true)
    ))

    val rows = data.map { case (k, v) => org.apache.spark.sql.Row(k, v) }
    spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
  }
}
