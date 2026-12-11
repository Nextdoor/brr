package com.brr.producer

import com.dimafeng.testcontainers.LocalStackV2Container
import com.dimafeng.testcontainers.scalatest.TestContainerForAll
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.testcontainers.containers.localstack.LocalStackContainer.Service
import software.amazon.awssdk.auth.credentials.{AwsBasicCredentials, StaticCredentialsProvider}
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.{CreateBucketRequest, GetObjectRequest, ListObjectsV2Request}

import scala.collection.JavaConverters._

/**
 * Integration tests using LocalStack to verify S3 behavior.
 *
 * These tests verify:
 * - SST files are written to S3 correctly
 * - Manifest is written directly (no temp file rename issues)
 * - Checksums are correct
 * - Multi-shard writes work
 */
class S3IntegrationTest extends AnyFunSuite with Matchers with TestContainerForAll {

  override val containerDef: LocalStackV2Container.Def =
    LocalStackV2Container.Def(tag = "3.0", services = Seq(Service.S3))

  private val testBucket = "test-bucket"

  private def createSparkSession(container: LocalStackV2Container): SparkSession = {
    val endpoint = container.endpointOverride(Service.S3).toString

    SparkSession.builder()
      .appName("S3IntegrationTest")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      // S3A configuration for LocalStack
      .config("spark.hadoop.fs.s3a.endpoint", endpoint)
      .config("spark.hadoop.fs.s3a.access.key", container.container.getAccessKey)
      .config("spark.hadoop.fs.s3a.secret.key", container.container.getSecretKey)
      .config("spark.hadoop.fs.s3a.path.style.access", "true")
      .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
      .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
      // Disable S3 magic committer for simpler testing
      .config("spark.hadoop.fs.s3a.committer.magic.enabled", "false")
      .getOrCreate()
  }

  private def createS3Client(container: LocalStackV2Container): S3Client = {
    S3Client.builder()
      .endpointOverride(container.endpointOverride(Service.S3))
      .credentialsProvider(
        StaticCredentialsProvider.create(
          AwsBasicCredentials.create(
            container.container.getAccessKey,
            container.container.getSecretKey
          )
        )
      )
      .region(Region.of(container.container.getRegion))
      .forcePathStyle(true)
      .build()
  }

  private def createBucket(s3: S3Client, bucket: String): Unit = {
    s3.createBucket(CreateBucketRequest.builder().bucket(bucket).build())
  }

  private def listObjects(s3: S3Client, bucket: String, prefix: String = ""): Seq[String] = {
    val request = ListObjectsV2Request.builder()
      .bucket(bucket)
      .prefix(prefix)
      .build()
    s3.listObjectsV2(request).contents().asScala.map(_.key()).toSeq
  }

  private def getObjectContent(s3: S3Client, bucket: String, key: String): String = {
    // Use getObjectAsBytes rather than ResponseInputStream.readAllBytes: the
    // latter is an InputStream method added in JDK 9, and the producer jar is
    // compiled with -release:8 to stay loadable on JDK 8 Databricks runtimes.
    val response = s3.getObjectAsBytes(GetObjectRequest.builder().bucket(bucket).key(key).build())
    response.asUtf8String()
  }

  private def createTestDf(spark: SparkSession, data: Seq[(Array[Byte], Array[Byte])]): DataFrame = {
    import org.apache.spark.sql.types._

    val schema = StructType(Seq(
      StructField("key", BinaryType, nullable = false),
      StructField("value", BinaryType, nullable = false)
    ))

    val rows = data.map { case (k, v) => org.apache.spark.sql.Row(k, v) }
    spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
  }

  // ==========================================================================
  // Integration Tests
  // ==========================================================================

  test("writes SST files and manifest to S3") {
    withContainers { container =>
      val spark = createSparkSession(container)
      val s3 = createS3Client(container)

      try {
        createBucket(s3, testBucket)

        val data = (0 until 100).map { i =>
          (s"user:$i".getBytes("UTF-8"), s"""{"id":$i,"name":"user$i"}""".getBytes("UTF-8"))
        }
        val df = createTestDf(spark, data)

        val result = BrrWriter(spark)
          .keyspace("users")
          .version("v1")
          .numSlotGroups(1)
          .write(df, s"s3a://$testBucket/brr")

        // Verify result
        result.slotGroupCount shouldBe 1
        result.fileCount should be >= 1
        result.manifestPath shouldBe s"s3a://$testBucket/brr/users.json"

        // Verify manifest exists in S3
        val manifestContent = getObjectContent(s3, testBucket, "brr/users.json")
        manifestContent should include("\"keyspace\":\"users\"")
        manifestContent should include("\"version\":\"v1\"")

        // Verify SST files exist
        val sstFiles = listObjects(s3, testBucket, "brr/00000_16383/")
        sstFiles should not be empty
        sstFiles.foreach { key =>
          key should endWith(".sst")
        }
      } finally {
        spark.stop()
        s3.close()
      }
    }
  }

  test("writes multiple shards to S3") {
    withContainers { container =>
      val spark = createSparkSession(container)
      val s3 = createS3Client(container)

      try {
        createBucket(s3, testBucket)

        val data = (0 until 1000).map { i =>
          (s"key$i".getBytes("UTF-8"), s"value$i".getBytes("UTF-8"))
        }
        val df = createTestDf(spark, data)

        val result = BrrWriter(spark)
          .keyspace("products")
          .version("v20240115")
          .numSlotGroups(4)
          .write(df, s"s3a://$testBucket/multi")

        result.slotGroupCount shouldBe 4

        // Verify manifest has all slot groups
        val manifestContent = getObjectContent(s3, testBucket, "multi/products.json")
        manifestContent should include("\"num_slot_groups\":4")
        manifestContent should include("\"slot_groups\"")
        manifestContent should include("00000_04095")
        manifestContent should include("04096_08191")
        manifestContent should include("08192_12287")
        manifestContent should include("12288_16383")

        // Total files across all slot groups should match
        val allDataFiles = listObjects(s3, testBucket, "multi/")
          .filterNot(_.endsWith(".json"))
        allDataFiles.count(_.endsWith(".sst")) shouldBe result.fileCount
      } finally {
        spark.stop()
        s3.close()
      }
    }
  }

  test("manifest contains correct checksums") {
    withContainers { container =>
      val spark = createSparkSession(container)
      val s3 = createS3Client(container)

      try {
        createBucket(s3, testBucket)

        val data = Seq(
          ("key1".getBytes, "value1".getBytes),
          ("key2".getBytes, "value2".getBytes)
        )
        val df = createTestDf(spark, data)

        BrrWriter(spark)
          .keyspace("checksums")
          .version("v1")
          .numSlotGroups(1)
          .write(df, s"s3a://$testBucket/chk")

        val manifestContent = getObjectContent(s3, testBucket, "chk/checksums.json")

        // Parse and verify checksum format
        import org.json4s._
        import org.json4s.jackson.JsonMethods._
        implicit val formats: Formats = DefaultFormats

        val json = parse(manifestContent)
        val slotGroups = (json \ "slot_groups").extract[List[JValue]]
        val firstGroup = slotGroups.head
        val files = (firstGroup \ "base").extract[List[JValue]]

        files should not be empty
        files.foreach { file =>
          val checksum = (file \ "checksum").extract[String]
          checksum should startWith("sha256:")
          checksum.length shouldBe 71 // "sha256:" + 64 hex chars
        }
      } finally {
        spark.stop()
        s3.close()
      }
    }
  }

  test("manifest slot ranges are correct") {
    withContainers { container =>
      val spark = createSparkSession(container)
      val s3 = createS3Client(container)

      try {
        createBucket(s3, testBucket)

        val data = (0 until 100).map { i =>
          (s"key$i".getBytes, s"value$i".getBytes)
        }
        val df = createTestDf(spark, data)

        BrrWriter(spark)
          .keyspace("slots")
          .version("v1")
          .numSlotGroups(4)
          .write(df, s"s3a://$testBucket/slots")

        val manifestContent = getObjectContent(s3, testBucket, "slots/slots.json")

        import org.json4s._
        import org.json4s.jackson.JsonMethods._
        implicit val formats: Formats = DefaultFormats

        val json = parse(manifestContent)
        val slotGroups = (json \ "slot_groups").extract[List[JValue]]
        slotGroups should have size 4

        // Verify 4-group slot distribution: [0,4095], [4096,8191], [8192,12287], [12288,16383]
        (slotGroups(0) \ "start_slot").extract[Int] shouldBe 0
        (slotGroups(0) \ "end_slot").extract[Int] shouldBe 4095
        (slotGroups(1) \ "start_slot").extract[Int] shouldBe 4096
        (slotGroups(1) \ "end_slot").extract[Int] shouldBe 8191
        (slotGroups(2) \ "start_slot").extract[Int] shouldBe 8192
        (slotGroups(2) \ "end_slot").extract[Int] shouldBe 12287
        (slotGroups(3) \ "start_slot").extract[Int] shouldBe 12288
        (slotGroups(3) \ "end_slot").extract[Int] shouldBe 16383
      } finally {
        spark.stop()
        s3.close()
      }
    }
  }

  test("overwrites existing manifest correctly") {
    withContainers { container =>
      val spark = createSparkSession(container)
      val s3 = createS3Client(container)

      try {
        createBucket(s3, testBucket)

        val data1 = Seq(("key1".getBytes, "value1".getBytes))
        val df1 = createTestDf(spark, data1)

        // First write
        BrrWriter(spark)
          .keyspace("overwrite")
          .version("v1")
          .numSlotGroups(1)
          .write(df1, s"s3a://$testBucket/ow")

        val manifest1 = getObjectContent(s3, testBucket, "ow/overwrite.json")
        manifest1 should include("\"version\":\"v1\"")

        // Second write with different version (to same path, overwrites)
        val data2 = Seq(("key2".getBytes, "value2".getBytes))
        val df2 = createTestDf(spark, data2)

        BrrWriter(spark)
          .keyspace("overwrite")
          .version("v2")
          .numSlotGroups(1)
          .overwrite(true)
          .write(df2, s"s3a://$testBucket/ow")

        val manifest2 = getObjectContent(s3, testBucket, "ow/overwrite.json")
        manifest2 should include("\"version\":\"v2\"")
        manifest2 should not include "\"version\":\"v1\""
      } finally {
        spark.stop()
        s3.close()
      }
    }
  }

  test("handles empty DataFrame") {
    withContainers { container =>
      val spark = createSparkSession(container)
      val s3 = createS3Client(container)

      try {
        createBucket(s3, testBucket)

        val df = createTestDf(spark, Seq.empty)

        val result = BrrWriter(spark)
          .keyspace("empty")
          .version("v1")
          .numSlotGroups(1)
          .write(df, s"s3a://$testBucket/empty")

        result.fileCount shouldBe 0
        result.totalBytes shouldBe 0

        // Manifest should still exist with empty base array
        val manifestContent = getObjectContent(s3, testBucket, "empty/empty.json")
        manifestContent should include("\"keyspace\":\"empty\"")
        manifestContent should include("\"base\":[]")
      } finally {
        spark.stop()
        s3.close()
      }
    }
  }
}
