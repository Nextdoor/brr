package com.brr.producer

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.file.Files
import scala.util.Random

class SortedSliceMergeTest extends AnyFunSuite with Matchers {

  test("k-way merge emits unique keys in sorted order with newest slice winning") {
    val newest = stream(0, Seq("a" -> "new-a", "c" -> "new-c"))
    val older = stream(1, Seq("a" -> "old-a", "b" -> "old-b", "d" -> "old-d"))

    val out = SortedSliceMerge
      .merge(Seq(newest, older), "source", "1", slotGroupId = 0)
      .map { case (key, value) => text(key) -> text(value) }
      .toSeq

    out shouldBe Seq(
      "a" -> "new-a",
      "b" -> "old-b",
      "c" -> "new-c",
      "d" -> "old-d"
    )
  }

  test("k-way merge matches newest-wins reference for randomized multi-slice inputs") {
    val random = new Random(0x5eed)
    val sliceCount = 7
    val keyPool = (0 until 80).map(index => f"k$index%03d")
    val sliceRows = (0 until sliceCount).map { sliceIndex =>
      random
        .shuffle(keyPool)
        .take(25 + random.nextInt(20))
        .distinct
        .sortWith { case (left, right) => FileUtils.compareBytes(bytes(left), bytes(right)) < 0 }
        .map(key => key -> s"slice-$sliceIndex-$key")
    }

    val streams = sliceRows.zipWithIndex.map { case (rows, sliceIndex) =>
      stream(sliceIndex, rows)
    }
    val actual = SortedSliceMerge
      .merge(streams, "source", "1", slotGroupId = 0)
      .map { case (key, value) => text(key) -> text(value) }
      .toSeq

    val expected = sliceRows.zipWithIndex
      .flatMap { case (rows, sliceIndex) =>
        rows.map { case (key, value) => (key, value, sliceIndex) }
      }
      .groupBy(_._1)
      .map { case (key, versions) =>
        val winner = versions.minBy(_._3)
        key -> winner._2
      }
      .toSeq
      .sortWith { case ((left, _), (right, _)) =>
        FileUtils.compareBytes(bytes(left), bytes(right)) < 0
      }

    actual shouldBe expected
  }

  test("empty slices and null rows are skipped") {
    val newest = SortedSliceStream(
      PlannedInputSlice(0, Map("region" -> "us-east")),
      Iterator(
        SortedSliceRow(null, bytes("drop-null-key")),
        SortedSliceRow(bytes("a"), null),
        SortedSliceRow(bytes("b"), bytes("new-b"))
      )
    )
    val older = stream(1, Seq("a" -> "old-a"))

    val out = SortedSliceMerge
      .merge(Seq(newest, older), "source", "1", slotGroupId = 0)
      .map { case (key, value) => text(key) -> text(value) }
      .toSeq

    out shouldBe Seq("a" -> "old-a", "b" -> "new-b")
  }

  test("same-slice duplicate keys with different values keep the last value in slice order") {
    val newest = stream(0, Seq("a" -> "new-a-1", "a" -> "new-a-2", "b" -> "new-b"))
    val older = stream(1, Seq("a" -> "old-a-1", "a" -> "old-a-2", "c" -> "old-c"))

    val out = SortedSliceMerge
      .merge(Seq(newest, older), "source", "1", slotGroupId = 3)
      .map { case (key, value) => text(key) -> text(value) }
      .toSeq

    out shouldBe Seq(
      "a" -> "new-a-2",
      "b" -> "new-b",
      "c" -> "old-c"
    )
  }

  test("same-slice out-of-order keys are rejected") {
    val outOfOrder = stream(0, Seq("b" -> "one", "a" -> "two"))

    val ex = intercept[IllegalArgumentException] {
      SortedSliceMerge.merge(Seq(outOfOrder), "source", "1", slotGroupId = 4).toSeq
    }

    ex.getMessage should include("out-of-order")
    ex.getMessage should include("slotGroupId=4")
  }

  test("byte ordering treats high-bit bytes as unsigned") {
    val left = SortedSliceStream(
      PlannedInputSlice(0, Map("region" -> "us-east")),
      Iterator(
        SortedSliceRow(Array[Byte](0x00.toByte), bytes("zero")),
        SortedSliceRow(Array[Byte](0x7f.toByte), bytes("sevenf")),
        SortedSliceRow(Array[Byte](0x80.toByte), bytes("eighty")),
        SortedSliceRow(Array[Byte](0xff.toByte), bytes("ff"))
      )
    )

    val out = SortedSliceMerge
      .merge(Seq(left), "source", "1", slotGroupId = 0)
      .map { case (key, value) => key.head -> text(value) }
      .toSeq

    out shouldBe Seq(
      0x00.toByte -> "zero",
      0x7f.toByte -> "sevenf",
      0x80.toByte -> "eighty",
      0xff.toByte -> "ff"
    )
  }

  test("slot-group routing mismatches are rejected when keyspace validation is enabled") {
    val key = bytes("misrouted")
    val computed = BrrWriter.computeSlotGroupId("users", 2, key)
    val wrongSlotGroupId = if (computed == 0) 1 else 0
    val rows = SortedSliceStream(
      PlannedInputSlice(0, Map("region" -> "us-east")),
      Iterator(SortedSliceRow(key, bytes("value")))
    )

    val ex = intercept[IllegalArgumentException] {
      SortedSliceMerge
        .merge(
          Seq(rows),
          "source",
          "1",
          slotGroupId = wrongSlotGroupId,
          keyspace = Some("users"),
          numSlotGroups = 2
        )
        .toSeq
    }

    ex.getMessage should include("slot-group routing mismatch")
    ex.getMessage should include(s"computedSlotGroupId=$computed")
  }

  test("inputSlices JSON is parsed and ordered without public ordinals") {
    val input = SortedSliceExport.parseInputSlices(
      """
        |{
        |  "sourceType": "deltaTable",
        |  "sourceTable": "catalog.schema.keyspace_slices",
        |  "slices": [
        |    {"partitionValues": {"region": "us-east", "version": "20260607"}},
        |    {"partitionValues": {"region": "us-east", "version": "20260606"}}
        |  ]
        |}
        |""".stripMargin)

    input.sourceType shouldBe "deltaTable"
    input.sourceTable shouldBe "catalog.schema.keyspace_slices"
    input.slices.map(_.partitionValues("version")) shouldBe Seq("20260607", "20260606")
  }

  test("inputSlices JSON trims selector keys and values before planning") {
    val input = SortedSliceExport.parseInputSlices(
      """
        |{
        |  "sourceType": " deltaTable ",
        |  "sourceTable": " catalog.schema.keyspace_slices ",
        |  "slices": [
        |    {"partitionValues": {" region ": " us-east ", " version ": " 20260607 "}}
        |  ]
        |}
        |""".stripMargin)

    input.sourceType shouldBe "deltaTable"
    input.sourceTable shouldBe "catalog.schema.keyspace_slices"
    input.slices.head.partitionValues shouldBe Map("region" -> "us-east", "version" -> "20260607")
  }

  test("inputSlices JSON rejects empty slice arrays") {
    val ex = intercept[IllegalArgumentException] {
      SortedSliceExport.parseInputSlices(
        """{"sourceType":"deltaTable","sourceTable":"catalog.schema.table","slices":[]}"""
      )
    }

    ex.getMessage should include("inputSlices.slices must not be empty")
  }

  test("merged slice values are compressed when written with compressValues") {
    // The sorted-slice export path merges first and compresses at the sink, so
    // dedupe compares raw values and the stored bytes are zstd frames.
    val large = "x" * 4096
    val newest = stream(0, Seq("a" -> large, "b" -> "small"))
    val older = stream(1, Seq("a" -> "old-a", "c" -> large))
    val merged = SortedSliceMerge.merge(Seq(newest, older), "source", "1", slotGroupId = 0)

    val tempDir = Files.createTempDirectory("brr-sorted-slice-compress")
    try {
      val config = WriterConfig(
        keyspace = "ks",
        version = "v1",
        outputPath = tempDir.toUri.toString.stripSuffix("/"),
        targetSstSize = 1024L * 1024L,
        numSlotGroups = 1,
        compression = "none",
        compressValues = true
      )
      val out = SstPartitionWriter
        .writeKv(merged, slotGroupId = 0, config, new org.apache.hadoop.conf.Configuration(), partitionId = 0)
        .toSeq
      out should have size 1

      val stored = readSst(out.head.path)
      stored.map(_._1) shouldBe Seq("a", "b", "c")
      stored.foreach { case (key, value) =>
        key match {
          case "b" =>
            value shouldBe bytes("small")
          case _ =>
            value.take(4) shouldBe ValueCompressor.ZstdMagic
            com.github.luben.zstd.Zstd.decompress(value, large.length) shouldBe bytes(large)
        }
      }
    } finally {
      Files.walk(tempDir).sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
    }
  }

  private def readSst(path: String): Seq[(String, Array[Byte])] = {
    val localPath = java.nio.file.Paths.get(new java.net.URI(path)).toString
    val options = new org.rocksdb.Options()
    val readOptions = new org.rocksdb.ReadOptions()
    val reader = new org.rocksdb.SstFileReader(options)
    var iterator: org.rocksdb.SstFileReaderIterator = null
    val entries = scala.collection.mutable.ArrayBuffer.empty[(String, Array[Byte])]
    try {
      reader.open(localPath)
      iterator = reader.newIterator(readOptions)
      iterator.seekToFirst()
      while (iterator.isValid) {
        entries += ((text(iterator.key()), iterator.value()))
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

  private def stream(index: Int, rows: Seq[(String, String)]): SortedSliceStream =
    SortedSliceStream(
      PlannedInputSlice(index, Map("region" -> "us-east")),
      rows.iterator.map { case (key, value) => SortedSliceRow(bytes(key), bytes(value)) }
    )

  private def bytes(value: String): Array[Byte] =
    value.getBytes("UTF-8")

  private def text(value: Array[Byte]): String =
    new String(value, "UTF-8")
}
