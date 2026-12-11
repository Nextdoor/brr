package com.brr.producer

import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.Row
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.nio.file.{Files, Path}

class BrrWriterStreamingTest extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private var tempDir: Path = _
  private val hadoopConf = new Configuration()

  override def beforeAll(): Unit = {
    tempDir = Files.createTempDirectory("brr-streaming-test")
  }

  override def afterAll(): Unit = {
    if (tempDir != null) {
      deleteRecursively(tempDir.toFile)
    }
  }

  test("writePartitionStreaming returns empty for empty input") {
    val conf = writerConfig("empty")
    val out = BrrWriter.writePartitionStreaming(Iterator.empty, conf, hadoopConf).toSeq
    out shouldBe empty
  }

  test("writePartitionStreaming writes grouped slot group rows") {
    val conf = writerConfig("grouped")
    val rows = Iterator(
      Row("a".getBytes("UTF-8"), "va".getBytes("UTF-8"), 0),
      Row("b".getBytes("UTF-8"), "vb".getBytes("UTF-8"), 0),
      Row("c".getBytes("UTF-8"), "vc".getBytes("UTF-8"), 1),
      Row("d".getBytes("UTF-8"), "vd".getBytes("UTF-8"), 1)
    )

    val out = BrrWriter.writePartitionStreaming(rows, conf, hadoopConf, partitionId = 7).toSeq

    out should have size 2
    out.map(_.slotGroupId).toSet shouldBe Set(0, 1)
    out.foreach { info =>
      info.sizeBytes should be > 0L
      pathExists(info.path) shouldBe true
      info.path should fullyMatch regex """.*/[0-9a-f]{64}\.sst"""
    }
  }

  test("writePartitionStreaming produces identical filenames across reruns of the same input") {
    def runOnce(name: String): Seq[FileInfo] = {
      val conf = writerConfig(name)
      val rows = Iterator(
        Row("a".getBytes("UTF-8"), "va".getBytes("UTF-8"), 0),
        Row("b".getBytes("UTF-8"), "vb".getBytes("UTF-8"), 0),
        Row("c".getBytes("UTF-8"), "vc".getBytes("UTF-8"), 1),
        Row("d".getBytes("UTF-8"), "vd".getBytes("UTF-8"), 1)
      )
      BrrWriter.writePartitionStreaming(rows, conf, hadoopConf, partitionId = 3).toSeq
    }

    val run1 = runOnce("determinism-1")
    val run2 = runOnce("determinism-2")

    val name1 = run1.map(_.path.split('/').last).sorted
    val name2 = run2.map(_.path.split('/').last).sorted
    name1 shouldBe name2
    // The file-content SHA-256 in `checksum` legitimately differs across
    // runs because RocksDB stamps wall-clock timestamps and a unique session
    // id into every SST. The filename, derived from the input key/value
    // stream, is what gives reruns a stable identity.
  }

  test("writePartitionStreaming reports the checksum of the bytes it actually stored") {
    val conf = writerConfig("checksum-matches-stored-bytes")
    val rows = Iterator(
      Row("a".getBytes("UTF-8"), "va".getBytes("UTF-8"), 0),
      Row("c".getBytes("UTF-8"), "vc".getBytes("UTF-8"), 1)
    )

    val out = BrrWriter.writePartitionStreaming(rows, conf, hadoopConf, partitionId = 3).toSeq

    out should have size 2
    out.foreach { info =>
      s"sha256:${FileUtils.computeSha256(localFile(info.path))}" shouldBe info.checksum
      info.sizeBytes shouldBe localFile(info.path).length()
    }
  }

  test("a second write of the same input adopts the published object instead of replacing it") {
    def runOnce(): Seq[FileInfo] = {
      val conf = writerConfig("republish")
      val rows = Iterator(
        Row("a".getBytes("UTF-8"), "va".getBytes("UTF-8"), 0),
        Row("c".getBytes("UTF-8"), "vc".getBytes("UTF-8"), 1)
      )
      BrrWriter.writePartitionStreaming(rows, conf, hadoopConf, partitionId = 3).toSeq
    }

    val first = runOnce()
    val second = runOnce()

    // Same rows, same destinations: the second run must report the stored digest, not its own.
    first.map(_.path).sorted shouldBe second.map(_.path).sorted
    first.map(_.checksum).sorted shouldBe second.map(_.checksum).sorted

    (first ++ second).foreach { info =>
      pathExists(info.path) shouldBe true
      s"sha256:${FileUtils.computeSha256(localFile(info.path))}" shouldBe info.checksum
      info.sizeBytes shouldBe localFile(info.path).length()
      withClue(s"second write must not leave an extra object beside ${info.path}: ") {
        sstCountBesidePath(info.path) shouldBe 1
      }
    }
  }

  test("verifyPublishedFiles rejects a manifest whose file was replaced after being recorded") {
    val conf = writerConfig("verify-published")
    val rows = Iterator(
      Row("a".getBytes("UTF-8"), "va".getBytes("UTF-8"), 0),
      Row("c".getBytes("UTF-8"), "vc".getBytes("UTF-8"), 1)
    )

    val written = BrrWriter.writePartitionStreaming(rows, conf, hadoopConf, partitionId = 3).toSeq
    written should have size 2

    def verify(): Unit =
      BrrWriteResultBuilder.verifyPublishedFiles(
        hadoopConf,
        conf.outputPath,
        conf.keyspace,
        conf.version,
        written
      )

    verify()

    val replaced = written.head
    Files.write(localFile(replaced.path).toPath, "different bytes entirely".getBytes("UTF-8"))

    val ex = intercept[IllegalStateException](verify())
    ex.getMessage should include("no longer match what was written")
    ex.getMessage should include(replaced.path)
  }

  test("publishIfAbsent flags an adopted object and reports the stored bytes, not its own") {
    val dir = tempDir.resolve("publish-if-absent")
    Files.createDirectories(dir)
    val destPath = new org.apache.hadoop.fs.Path(dir.resolve("object.sst").toUri.toString)
    val fs = destPath.getFileSystem(hadoopConf)

    def publish(contents: String): FileUtils.PublishedFile = {
      val local = Files.createTempFile("brr-publish-", ".sst").toFile
      Files.write(local.toPath, contents.getBytes("UTF-8"))
      FileUtils.publishIfAbsent(local, destPath, fs, FileUtils.computeSha256(local), local.length())
    }

    val first = publish("original")
    first.adopted shouldBe false

    val second = publish("a replacement of a different length")
    second.adopted shouldBe true
    second.sha256 shouldBe first.sha256
    second.sizeBytes shouldBe first.sizeBytes
  }

  test("writePartitionStreaming skips rows with null key or value") {
    val conf = writerConfig("null-key")
    val rows = Iterator(
      Row(null, "value".getBytes("UTF-8"), 0),
      Row("good".getBytes("UTF-8"), null, 0),
      Row("a".getBytes("UTF-8"), "va".getBytes("UTF-8"), 0)
    )

    val out = BrrWriter.writePartitionStreaming(rows, conf, hadoopConf).toSeq

    out should have size 1
    out.head.slotGroupId shouldBe 0
    pathExists(out.head.path) shouldBe true
  }

  test("writePartitionStreaming returns empty when every row has a null key or value") {
    val conf = writerConfig("all-null")
    val rows = Iterator(
      Row(null, "value".getBytes("UTF-8"), 0),
      Row("k".getBytes("UTF-8"), null, 1)
    )

    val out = BrrWriter.writePartitionStreaming(rows, conf, hadoopConf).toSeq
    out shouldBe empty
  }

  test("writePartitionStreaming fails if a slot group appears in multiple groups") {
    val conf = writerConfig("repeated-slotgroup")
    val rows = Iterator(
      Row("a".getBytes("UTF-8"), "va".getBytes("UTF-8"), 0),
      Row("b".getBytes("UTF-8"), "vb".getBytes("UTF-8"), 1),
      Row("c".getBytes("UTF-8"), "vc".getBytes("UTF-8"), 0)
    )

    val ex = intercept[IllegalArgumentException] {
      BrrWriter.writePartitionStreaming(rows, conf, hadoopConf).toSeq
    }

    ex.getMessage should include("grouped by slot_group_id")
  }

  test("writeRowsBySlotGroup routes interleaved rows using selector") {
    val conf = writerConfig("selector-routing")
    val rows = Iterator(
      Row("a".getBytes("UTF-8"), "va".getBytes("UTF-8")),
      Row("b".getBytes("UTF-8"), "vb".getBytes("UTF-8")),
      Row("c".getBytes("UTF-8"), "vc".getBytes("UTF-8")),
      Row("d".getBytes("UTF-8"), "vd".getBytes("UTF-8"))
    )

    val out = SstPartitionWriter.writeRowsBySlotGroup(
      rows = rows,
      config = conf,
      hadoopConf = hadoopConf,
      partitionId = 9,
      slotGroupSelector = key => (key.head.toChar - 'a') % 2
    ).toSeq

    out should have size 2
    out.map(_.slotGroupId).toSet shouldBe Set(0, 1)
    out.foreach { info =>
      info.path should fullyMatch regex """.*/[0-9a-f]{64}\.sst"""
      pathExists(info.path) shouldBe true
    }
  }

  test("writeRowsBySlotGroup fails when selector returns invalid slot group") {
    val conf = writerConfig("selector-invalid")
    val rows = Iterator(
      Row("a".getBytes("UTF-8"), "va".getBytes("UTF-8"))
    )

    val ex = intercept[IllegalArgumentException] {
      SstPartitionWriter.writeRowsBySlotGroup(
        rows = rows,
        config = conf,
        hadoopConf = hadoopConf,
        partitionId = 1,
        slotGroupSelector = _ => 999
      ).toSeq
    }

    ex.getMessage should include("outside expected range")
  }

  test("writeRowsBySlotGroup returns outputs for all touched slot groups (regression)") {
    val conf = writerConfig("selector-four-slotgroups", numSlotGroups = 4)
    val rows = Iterator(
      Row("a".getBytes("UTF-8"), "va".getBytes("UTF-8")),
      Row("b".getBytes("UTF-8"), "vb".getBytes("UTF-8")),
      Row("c".getBytes("UTF-8"), "vc".getBytes("UTF-8")),
      Row("d".getBytes("UTF-8"), "vd".getBytes("UTF-8")),
      Row("e".getBytes("UTF-8"), "ve".getBytes("UTF-8")),
      Row("f".getBytes("UTF-8"), "vf".getBytes("UTF-8"))
    )

    val out = SstPartitionWriter.writeRowsBySlotGroup(
      rows = rows,
      config = conf,
      hadoopConf = hadoopConf,
      partitionId = 11,
      slotGroupSelector = key => (key.head.toChar - 'a') % 4
    ).toVector

    out.map(_.slotGroupId).sorted shouldBe Seq(0, 1, 2, 3)
    out.foreach { info =>
      info.path should fullyMatch regex """.*/[0-9a-f]{64}\.sst"""
      pathExists(info.path) shouldBe true
    }
  }

  test("writeKv writes one sorted key/value stream for a slot group") {
    val conf = writerConfig("write-kv")
    val rows = Iterator(
      "a".getBytes("UTF-8") -> "va".getBytes("UTF-8"),
      "b".getBytes("UTF-8") -> "vb".getBytes("UTF-8")
    )

    val out = SstPartitionWriter.writeKv(
      rows = rows,
      slotGroupId = 1,
      config = conf,
      hadoopConf = hadoopConf,
      partitionId = 12
    ).toSeq

    out should have size 1
    out.head.slotGroupId shouldBe 1
    out.head.path should fullyMatch regex """.*/[0-9a-f]{64}\.sst"""
    pathExists(out.head.path) shouldBe true
  }

  test("writeKv with compressValues stores large compressible values as zstd frames") {
    val conf = writerConfig("write-kv-compress").copy(compressValues = true)
    val small = "vb".getBytes("UTF-8")
    val large = Array.fill[Byte](4096)('x'.toByte)
    val rows = Iterator(
      "a".getBytes("UTF-8") -> large,
      "b".getBytes("UTF-8") -> small
    )

    val out = SstPartitionWriter.writeKv(rows, slotGroupId = 1, config = conf, hadoopConf = hadoopConf, partitionId = 13).toSeq
    out should have size 1

    val entries = readSstEntries(out.head.path)
    entries.map(e => new String(e._1, "UTF-8")) shouldBe Seq("a", "b")
    val storedLarge = entries(0)._2
    storedLarge.length should be < large.length
    storedLarge.take(4) shouldBe ValueCompressor.ZstdMagic
    com.github.luben.zstd.Zstd.decompress(storedLarge, large.length) shouldBe large
    // At or below the 90-byte floor the value is byte-identical.
    entries(1)._2 shouldBe small
  }

  test("compressValues off leaves stored bytes and content-hash filenames unchanged") {
    val large = Array.fill[Byte](4096)('x'.toByte)
    def runOnce(name: String, compressValues: Boolean): (Array[Byte], String) = {
      val conf = writerConfig(name).copy(compressValues = compressValues)
      val rows = Iterator("a".getBytes("UTF-8") -> large)
      val out = SstPartitionWriter.writeKv(rows, slotGroupId = 0, config = conf, hadoopConf = hadoopConf, partitionId = 0).toSeq
      (readSstEntries(out.head.path).head._2, localFile(out.head.path).getName)
    }

    val (rawStored, rawName) = runOnce("compress-off-a", compressValues = false)
    val (rawStored2, rawName2) = runOnce("compress-off-b", compressValues = false)
    val (compressedStored, compressedName) = runOnce("compress-on-a", compressValues = true)
    val (_, compressedName2) = runOnce("compress-on-b", compressValues = true)

    rawStored shouldBe large
    rawStored2 shouldBe large
    rawName shouldBe rawName2
    // The digest hashes stored bytes, so compressing changes the filename
    // deterministically: stable across reruns, distinct from the raw file.
    compressedStored.take(4) shouldBe ValueCompressor.ZstdMagic
    compressedName shouldBe compressedName2
    compressedName should not be rawName
  }

  test("maxValueSize applies to the stored (compressed) bytes") {
    val large = Array.fill[Byte](4096)('x'.toByte)
    val base = writerConfig("max-value-post-compress").copy(maxValueSize = 1024)

    // Raw would be rejected ...
    val rejected = intercept[IllegalArgumentException] {
      SstPartitionWriter.writeKv(Iterator("a".getBytes("UTF-8") -> large), 0, base, hadoopConf, 0).toSeq
    }
    rejected.getMessage should include("Value size 4096 exceeds max 1024")
    rejected.getMessage should include("rawValueSize=4096")

    // ... but the compressed form fits, so the same value is accepted.
    val out = SstPartitionWriter.writeKv(
      Iterator("a".getBytes("UTF-8") -> large), 0, base.copy(compressValues = true), hadoopConf, 0).toSeq
    out should have size 1
    readSstEntries(out.head.path).head._2.length should be <= 1024
  }

  private def readSstEntries(path: String): Seq[(Array[Byte], Array[Byte])] = {
    val options = new org.rocksdb.Options()
    val readOptions = new org.rocksdb.ReadOptions()
    val reader = new org.rocksdb.SstFileReader(options)
    var iterator: org.rocksdb.SstFileReaderIterator = null
    val entries = scala.collection.mutable.ArrayBuffer.empty[(Array[Byte], Array[Byte])]
    try {
      reader.open(localFile(path).getPath)
      iterator = reader.newIterator(readOptions)
      iterator.seekToFirst()
      while (iterator.isValid) {
        entries += ((iterator.key(), iterator.value()))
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

  private def writerConfig(name: String, numSlotGroups: Int = 2): WriterConfig = {
    val outputRoot = tempDir.resolve(name).toUri.toString.stripSuffix("/")
    WriterConfig(
      keyspace = "test",
      version = "v1",
      outputPath = outputRoot,
      targetSstSize = 1024L * 1024L,
      numSlotGroups = numSlotGroups,
      compression = "none",
      maxKeySize = 1024 * 1024,
      maxValueSize = 1024 * 1024,
      compressionDictBytes = 0,
      dictTrainBytes = 0
    )
  }

  private def localFile(path: String): File = {
    val localPath =
      if (path.startsWith("file:")) java.nio.file.Paths.get(new java.net.URI(path))
      else java.nio.file.Paths.get(path)
    localPath.toFile
  }

  private def pathExists(path: String): Boolean = Files.exists(localFile(path).toPath)

  private def sstCountBesidePath(path: String): Int =
    localFile(path).getParentFile.listFiles().count(_.getName.endsWith(".sst"))

  private def deleteRecursively(file: File): Unit = {
    if (file.isDirectory) {
      file.listFiles().foreach(deleteRecursively)
    }
    file.delete()
  }
}
