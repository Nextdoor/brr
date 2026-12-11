package com.brr.producer

import org.json4s._
import org.json4s.jackson.Serialization
import org.json4s.jackson.Serialization.write

import scala.collection.mutable

/**
 * Builds manifest JSON for a keyspace.
 *
 * The manifest format matches the brr producer specification.
 */
class ManifestBuilder(
    val keyspace: String,
    val numSlotGroups: Int,
    val version: String
) {

  private val slotGroupFiles: mutable.Map[Int, mutable.ArrayBuffer[FileInfo]] =
    mutable.Map.empty

  /**
   * Add a file to a slot group.
   *
   * @param fileInfo File metadata
   */
  def addFile(fileInfo: FileInfo): Unit = {
    val files = slotGroupFiles.getOrElseUpdate(fileInfo.slotGroupId, mutable.ArrayBuffer.empty)
    files += fileInfo
  }

  /**
   * Add multiple files.
   *
   * @param fileInfos Sequence of file metadata
   */
  def addFiles(fileInfos: Seq[FileInfo]): Unit = {
    fileInfos.foreach(addFile)
  }

  /**
   * Build the manifest JSON string.
   *
   * Empty slot groups are valid and will have an empty files array in the manifest.
   * This can occur when no keys hash to a particular slot group, which is normal
   * behavior especially with small datasets or uneven key distributions.
   * Readers should handle empty slot groups gracefully.
   *
   * @return JSON string matching the producer spec format
   */
  def build(): String = {
    implicit val formats: Formats = Serialization.formats(NoTypeHints)

    val slotRanges = HashSlot.getGroupSlotRanges(numSlotGroups)

    val slotGroupsList = (0 until numSlotGroups).map { groupId =>
      val (startSlot, endSlot) = slotRanges(groupId)
      val files = slotGroupFiles.getOrElse(groupId, Seq.empty).toSeq

      val filesJson = files.map { f =>
        Map(
          "path" -> f.path,
          "checksum" -> f.checksum,
          "size_bytes" -> f.sizeBytes
        )
      }

      Map(
        "start_slot" -> startSlot,
        "end_slot" -> endSlot,
        "base" -> filesJson
      )
    }

    val manifest = Map(
      "keyspace" -> keyspace,
      "version" -> version,
      "num_slot_groups" -> numSlotGroups,
      "slot_groups" -> slotGroupsList
    )

    write(manifest)
  }

  /**
   * Build the manifest as a structured object.
   *
   * @return Manifest case class
   */
  def buildManifest(): Manifest = {
    val slotRanges = HashSlot.getGroupSlotRanges(numSlotGroups)

    val slotGroups = (0 until numSlotGroups).map { groupId =>
      val (startSlot, endSlot) = slotRanges(groupId)
      val files = slotGroupFiles.getOrElse(groupId, Seq.empty).toSeq

      val manifestFiles = files.map { f =>
        ManifestFile(f.path, f.checksum, f.sizeBytes)
      }

      ManifestSlotGroup(startSlot, endSlot, manifestFiles)
    }

    Manifest(keyspace, version, numSlotGroups, slotGroups)
  }
}

// Manifest data structures

case class ManifestFile(
    path: String,
    checksum: String,
    size_bytes: Long
)

case class ManifestSlotGroup(
    start_slot: Int,
    end_slot: Int,
    base: Seq[ManifestFile]
)

case class Manifest(
    keyspace: String,
    version: String,
    num_slot_groups: Int,
    slot_groups: Seq[ManifestSlotGroup]
)

object ManifestBuilder {

  /**
   * Create a manifest builder for a keyspace.
   *
   * @param keyspace Keyspace name
   * @param numSlotGroups Number of slot groups
   * @param version Version string
   * @return New ManifestBuilder instance
   */
  def apply(keyspace: String, numSlotGroups: Int, version: String): ManifestBuilder = {
    new ManifestBuilder(keyspace, numSlotGroups, version)
  }
}
