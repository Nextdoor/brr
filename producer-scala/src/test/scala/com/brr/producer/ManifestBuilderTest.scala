package com.brr.producer

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.json4s._
import org.json4s.jackson.JsonMethods._

class ManifestBuilderTest extends AnyFunSuite with Matchers {
  implicit val formats: Formats = DefaultFormats

  test("builds manifest for single slot group") {
    val builder = ManifestBuilder("users", 1, "v1")
    builder.addFile(FileInfo(0, "s3://bucket/data/users/00000_16383/file.sst", "sha256:abc123", 1000))

    val json = parse(builder.build())

    (json \ "keyspace").extract[String] shouldBe "users"
    (json \ "version").extract[String] shouldBe "v1"
    (json \ "num_slot_groups").extract[Int] shouldBe 1

    val slotGroups = (json \ "slot_groups").extract[List[JValue]]
    slotGroups should have size 1

    val group = slotGroups.head
    (group \ "start_slot").extract[Int] shouldBe 0
    (group \ "end_slot").extract[Int] shouldBe 16383

    val files = (group \ "base").extract[List[JValue]]
    files should have size 1
    (files.head \ "path").extract[String] shouldBe "s3://bucket/data/users/00000_16383/file.sst"
    (files.head \ "checksum").extract[String] shouldBe "sha256:abc123"
    (files.head \ "size_bytes").extract[Long] shouldBe 1000
  }

  test("builds manifest for multiple slot groups") {
    // 4 slot groups: [0,4095] [4096,8191] [8192,12287] [12288,16383]
    val builder = ManifestBuilder("products", 4, "v20240115")

    builder.addFile(FileInfo(0, "path/00000_04095/a.sst", "sha256:aaa", 100))
    builder.addFile(FileInfo(0, "path/00000_04095/b.sst", "sha256:bbb", 200))
    builder.addFile(FileInfo(1, "path/04096_08191/a.sst", "sha256:ccc", 150))
    builder.addFile(FileInfo(3, "path/12288_16383/a.sst", "sha256:ddd", 175))

    val json = parse(builder.build())

    (json \ "keyspace").extract[String] shouldBe "products"
    (json \ "version").extract[String] shouldBe "v20240115"
    (json \ "num_slot_groups").extract[Int] shouldBe 4

    val slotGroups = (json \ "slot_groups").extract[List[JValue]]
    slotGroups should have size 4

    // Verify slot ranges for 4 slot groups (power-of-2, even split)
    (slotGroups(0) \ "start_slot").extract[Int] shouldBe 0
    (slotGroups(0) \ "end_slot").extract[Int] shouldBe 4095
    (slotGroups(1) \ "start_slot").extract[Int] shouldBe 4096
    (slotGroups(1) \ "end_slot").extract[Int] shouldBe 8191
    (slotGroups(2) \ "start_slot").extract[Int] shouldBe 8192
    (slotGroups(2) \ "end_slot").extract[Int] shouldBe 12287
    (slotGroups(3) \ "start_slot").extract[Int] shouldBe 12288
    (slotGroups(3) \ "end_slot").extract[Int] shouldBe 16383

    // Verify file counts
    (slotGroups(0) \ "base").extract[List[JValue]] should have size 2
    (slotGroups(1) \ "base").extract[List[JValue]] should have size 1
    (slotGroups(2) \ "base").extract[List[JValue]] should have size 0  // empty group
    (slotGroups(3) \ "base").extract[List[JValue]] should have size 1
  }

  test("empty slot groups have empty file list") {
    val builder = ManifestBuilder("test", 2, "v1")
    builder.addFile(FileInfo(0, "path/a.sst", "sha256:aaa", 100))
    // Slot group 1 has no files

    val json = parse(builder.build())
    val slotGroups = (json \ "slot_groups").extract[List[JValue]]

    (slotGroups(0) \ "base").extract[List[JValue]] should have size 1
    (slotGroups(1) \ "base").extract[List[JValue]] should have size 0
  }

  test("addFiles adds multiple files") {
    val builder = ManifestBuilder("test", 1, "v1")
    val files = Seq(
      FileInfo(0, "path/a.sst", "sha256:aaa", 100),
      FileInfo(0, "path/b.sst", "sha256:bbb", 200),
      FileInfo(0, "path/c.sst", "sha256:ccc", 300)
    )
    builder.addFiles(files)

    val json = parse(builder.build())
    val slotGroups = (json \ "slot_groups").extract[List[JValue]]
    val group = slotGroups.head
    (group \ "base").extract[List[JValue]] should have size 3
  }

  test("buildManifest returns structured object") {
    val builder = ManifestBuilder("test", 2, "v1")
    builder.addFile(FileInfo(0, "path/a.sst", "sha256:aaa", 100))
    builder.addFile(FileInfo(1, "path/b.sst", "sha256:bbb", 200))

    val manifest = builder.buildManifest()

    manifest.keyspace shouldBe "test"
    manifest.version shouldBe "v1"
    manifest.num_slot_groups shouldBe 2
    manifest.slot_groups should have size 2

    manifest.slot_groups(0).base should have size 1
    manifest.slot_groups(1).base should have size 1
  }
}
