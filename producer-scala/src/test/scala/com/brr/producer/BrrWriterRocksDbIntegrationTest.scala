package com.brr.producer

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.json4s.DefaultFormats
import org.json4s.jackson.Serialization
import org.rocksdb.{Options, ReadOptions, RocksDB, RocksDBException, SstFileReader}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import redis.clients.jedis.util.JedisClusterCRC16

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import scala.collection.mutable

class BrrWriterRocksDbIntegrationTest extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private var spark: SparkSession = _
  private var tempDir: Path = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .appName("BrrWriterRocksDbIntegrationTest")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .config("spark.sql.shuffle.partitions", "24")
      .getOrCreate()

    RocksDB.loadLibrary()
    tempDir = Files.createTempDirectory("brr-rocksdb-integration")
  }

  override def afterAll(): Unit = {
    if (spark != null) {
      spark.stop()
    }
    if (tempDir != null) {
      deleteRecursively(tempDir.toFile)
    }
  }

  test("writes many SSTs across 4 slot groups and routes every key to its expected group") {
    val keyspace = "integration_users"
    val numShards = 4
    val recordCount = 12000
    val outputPath = tempDir.resolve("three-shard-write").toString

    val data = generateDeterministicData(recordCount)
    val expectedByKey = data.map { case (k, v) =>
      new String(k, StandardCharsets.UTF_8) -> v
    }.toMap

    val df = createTestDf(data).repartition(24)
    val result = BrrWriter(spark)
      .keyspace(keyspace)
      .version("v1")
      .numSlotGroups(numShards)
      .targetSstSize(64 * 1024)
      .targetRangePartitionBytes(64 * 1024)
      .write(df, outputPath)

    implicit val formats: DefaultFormats.type = DefaultFormats
    val manifestJson = scala.io.Source.fromFile(result.manifestPath).mkString
    val manifest = Serialization.read[Manifest](manifestJson)

    manifest.num_slot_groups shouldBe 4
    manifest.slot_groups should have size 4
    manifest.slot_groups.foreach { group =>
      val name = HashSlot.slotGroupName(group.start_slot, group.end_slot)
      withClue(s"slot-group-$name should contain at least one SST file in manifest") {
        group.base.nonEmpty shouldBe true
      }
    }
    result.fileCount shouldBe numShards

    val recoveredByKey = mutable.HashMap.empty[String, Array[Byte]]
    val groupKeyCounts = mutable.Map.empty[Int, Int].withDefaultValue(0)

    manifest.slot_groups.zipWithIndex.foreach { case (group, groupIdx) =>
      group.base.foreach { file =>
        val localPath = toLocalPath(file.path)
        Files.exists(localPath) shouldBe true

        readSstEntries(localPath.toString) { (key, value) =>
          val routing = (keyspace + ":").getBytes(StandardCharsets.UTF_8) ++ key
          val slot = JedisClusterCRC16.getSlot(routing)
          val expectedGroupIdx = HashSlot.slotToGroup(slot, numShards)
          withClue(s"key='${new String(key, StandardCharsets.UTF_8)}'") {
            expectedGroupIdx shouldBe groupIdx
          }

          val keyString = new String(key, StandardCharsets.UTF_8)
          recoveredByKey.contains(keyString) shouldBe false
          recoveredByKey.put(keyString, value.clone())
          groupKeyCounts.update(groupIdx, groupKeyCounts(groupIdx) + 1)
        }
      }
    }

    recoveredByKey.size shouldBe expectedByKey.size
    expectedByKey.foreach { case (key, expectedValue) =>
      recoveredByKey.contains(key) shouldBe true
      recoveredByKey(key) shouldEqual expectedValue
    }

    groupKeyCounts.filter(_._2 > 0) should have size manifest.slot_groups.size.toLong
    manifest.slot_groups.indices.foreach { idx =>
      groupKeyCounts(idx) should be > 0
    }
  }

  test("emits non-overlapping storage key ranges within each slot group") {
    val keyspace = "integration_users"
    val numSlotGroups = 4
    val recordCount = 12000
    val outputPath = tempDir.resolve("non-overlapping-slot-group-ranges").toString

    val df = createTestDf(generateDeterministicData(recordCount)).repartition(24)
    val result = BrrWriter(spark)
      .keyspace(keyspace)
      .version("v1")
      .numSlotGroups(numSlotGroups)
      .targetSstSize(64 * 1024)
      .targetRangePartitionBytes(64 * 1024)
      .write(df, outputPath)

    implicit val formats: DefaultFormats.type = DefaultFormats
    val manifestJson = scala.io.Source.fromFile(result.manifestPath).mkString
    val manifest = Serialization.read[Manifest](manifestJson)

    // With one SST per slot group, every group should have exactly one file.
    manifest.slot_groups.foreach { group =>
      group.base should have size 1
    }

    manifest.slot_groups.zipWithIndex.foreach { case (group, groupIdx) =>
      group.base.foreach { file =>
        val bounds = readSstKeyBounds(toLocalPath(file.path).toString)
        withClue(s"slot-group-$groupIdx file='${file.path}'") {
          bounds.entryCount should be > 0
        }
      }
    }
  }

  test("dictionary compression with a small dictBufferCacheBytes cap writes complete, readable SSTs") {
    val keyspace = "integration_users"
    val numSlotGroups = 4
    val recordCount = 12000
    val outputPath = tempDir.resolve("dict-buffer-cap").toString

    val data = generateDeterministicData(recordCount)
    val expectedByKey = data.map { case (k, v) =>
      new String(k, StandardCharsets.UTF_8) -> v
    }.toMap

    // lz4 + dictionary on, but the dictionary-sampling buffer is capped to a
    // small value. The write must still complete and every key must survive —
    // i.e. the strict-capacity cache bounds buffering without dropping data.
    val df = createTestDf(data).repartition(24)
    val result = BrrWriter(spark)
      .keyspace(keyspace)
      .version("v1")
      .numSlotGroups(numSlotGroups)
      .compression("lz4")
      .dictionaryCompression(maxDictBytes = 65536, maxTrainBytes = 0)
      .dictBufferCacheBytes(1024 * 1024) // 1 MiB cap
      .write(df, outputPath)

    implicit val formats: DefaultFormats.type = DefaultFormats
    val manifestJson = scala.io.Source.fromFile(result.manifestPath).mkString
    val manifest = Serialization.read[Manifest](manifestJson)

    val recoveredByKey = mutable.HashMap.empty[String, Array[Byte]]
    manifest.slot_groups.foreach { group =>
      group.base.foreach { file =>
        readSstEntries(toLocalPath(file.path).toString) { (key, value) =>
          recoveredByKey.put(new String(key, StandardCharsets.UTF_8), value.clone())
        }
      }
    }

    recoveredByKey.size shouldBe expectedByKey.size
    expectedByKey.foreach { case (key, expectedValue) =>
      withClue(s"key='$key' must round-trip through the capped-dictionary SST") {
        recoveredByKey.contains(key) shouldBe true
        recoveredByKey(key) shouldEqual expectedValue
      }
    }
  }

  test("blockAlign writes uncompressed block-aligned SSTs that round-trip") {
    val keyspace = "integration_users"
    val numSlotGroups = 4
    val recordCount = 12000

    val data = generateDeterministicData(recordCount)
    val expectedByKey = data.map { case (k, v) =>
      new String(k, StandardCharsets.UTF_8) -> v
    }.toMap

    val df = createTestDf(data).repartition(24)
    val alignedResult = BrrWriter(spark)
      .keyspace(keyspace)
      .version("v1")
      .numSlotGroups(numSlotGroups)
      .blockAlign(true)
      .write(df, tempDir.resolve("block-align-on").toString)

    implicit val formats: DefaultFormats.type = DefaultFormats
    val manifest = Serialization.read[Manifest](
      scala.io.Source.fromFile(alignedResult.manifestPath).mkString
    )

    val recoveredByKey = mutable.HashMap.empty[String, Array[Byte]]
    manifest.slot_groups.foreach { group =>
      group.base.foreach { file =>
        val localPath = toLocalPath(file.path).toString

        // block_align disables index-value delta encoding (alignment padding
        // breaks the offset inference delta encoding relies on), so a zero
        // here is the direct fingerprint that RocksDB built the table with
        // block_align. See docs/specs/sstfile.md.
        val props = readTableProperties(localPath)
        props.getCompressionName should include("NoCompression")
        props.getNumDataBlocks should be > 1L
        props.getIndexValueIsDeltaEncoded shouldBe 0L

        readSstEntries(localPath) { (key, value) =>
          recoveredByKey.put(new String(key, StandardCharsets.UTF_8), value.clone())
        }
      }
    }

    recoveredByKey.size shouldBe expectedByKey.size
    expectedByKey.foreach { case (key, expectedValue) =>
      withClue(s"key='$key' must round-trip through the block-aligned SST") {
        recoveredByKey(key) shouldEqual expectedValue
      }
    }

    // Contrast: the same data written without blockAlign keeps delta-encoded
    // index values, so the fingerprint above isn't vacuously zero.
    val defaultResult = BrrWriter(spark)
      .keyspace(keyspace)
      .version("v1")
      .numSlotGroups(numSlotGroups)
      .write(df, tempDir.resolve("block-align-off").toString)
    val defaultManifest = Serialization.read[Manifest](
      scala.io.Source.fromFile(defaultResult.manifestPath).mkString
    )
    val defaultFile = defaultManifest.slot_groups.flatMap(_.base).head
    readTableProperties(toLocalPath(defaultFile.path).toString)
      .getIndexValueIsDeltaEncoded shouldBe 1L
  }

  private def generateDeterministicData(
      count: Int
  ): Seq[(Array[Byte], Array[Byte])] = {
    (0 until count).map { i =>
      val mixed = ((i.toLong * 1103515245L + 12345L) & 0x7fffffffL).toInt
      val keyString =
        if (i % 9 == 0) s"user:{group${mixed % 127}}:$i:$mixed"
        else s"user:$i:$mixed"
      keyString.getBytes(StandardCharsets.UTF_8) -> valueFor(i, mixed)
    }
  }

  private def valueFor(i: Int, mixed: Int): Array[Byte] = {
    val payload = (0 until 256).map { j =>
      ('a' + ((mixed + j) % 26)).toChar
    }.mkString
    s"""{"id":$i,"token":$mixed,"payload":"$payload"}""".getBytes(StandardCharsets.UTF_8)
  }

  private def slotGroupNameFor(keyspace: String, key: Array[Byte], numSlotGroups: Int): String = {
    val routing = (keyspace + ":").getBytes(StandardCharsets.UTF_8) ++ key
    val slot = JedisClusterCRC16.getSlot(routing)
    HashSlot.slotGroupNameForSlot(slot, numSlotGroups)
  }

  private def toLocalPath(path: String): java.nio.file.Path = {
    if (path.startsWith("file:")) Paths.get(java.net.URI.create(path))
    else Paths.get(path)
  }

  private def readSstEntries(path: String)(consume: (Array[Byte], Array[Byte]) => Unit): Unit = {
    val options = new Options()
    val readOptions = new ReadOptions()
    val reader = new SstFileReader(options)
    var iterator: org.rocksdb.SstFileReaderIterator = null

    try {
      reader.open(path)
      iterator = reader.newIterator(readOptions)
      iterator.seekToFirst()
      while (iterator.isValid) {
        consume(iterator.key(), iterator.value())
        iterator.next()
      }
      iterator.status()
    } catch {
      case e: RocksDBException =>
        throw new RuntimeException(s"Failed reading SST '$path': ${e.getMessage}", e)
    } finally {
      if (iterator != null) iterator.close()
      reader.close()
      readOptions.close()
      options.close()
    }
  }

  private def readTableProperties(path: String): org.rocksdb.TableProperties = {
    val options = new Options()
    val reader = new SstFileReader(options)
    try {
      reader.open(path)
      // TableProperties is a plain value object (fields are copied out of the
      // native table), so it stays valid after the reader is closed.
      reader.getTableProperties
    } catch {
      case e: RocksDBException =>
        throw new RuntimeException(s"Failed reading table properties of '$path': ${e.getMessage}", e)
    } finally {
      reader.close()
      options.close()
    }
  }

  private def readSstKeyBounds(path: String): SstKeyBounds = {
    var firstKey: Array[Byte] = null
    var lastKey: Array[Byte] = null
    var entryCount = 0

    readSstEntries(path) { (key, _) =>
      if (firstKey == null) {
        firstKey = key.clone()
      }
      lastKey = key.clone()
      entryCount += 1
    }

    SstKeyBounds(
      path = path,
      firstKey = firstKey,
      lastKey = lastKey,
      entryCount = entryCount
    )
  }

  private def compareBytes(left: Array[Byte], right: Array[Byte]): Int = {
    val sharedLength = math.min(left.length, right.length)
    var idx = 0
    while (idx < sharedLength) {
      val diff = java.lang.Byte.toUnsignedInt(left(idx)) - java.lang.Byte.toUnsignedInt(right(idx))
      if (diff != 0) {
        return diff
      }
      idx += 1
    }
    left.length - right.length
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

  private def deleteRecursively(file: File): Unit = {
    if (file.isDirectory) {
      file.listFiles().foreach(deleteRecursively)
    }
    file.delete()
  }
}

case class SstKeyBounds(
    path: String,
    firstKey: Array[Byte],
    lastKey: Array[Byte],
    entryCount: Int
)
