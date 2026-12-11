package com.brr.producer

import org.slf4j.LoggerFactory

import java.util.Arrays
import scala.collection.mutable

private[producer] case class InputSlices(
    sourceType: String,
    sourceTable: String,
    slices: Seq[InputSlice]
) extends Serializable

private[producer] case class InputSlice(
    partitionValues: Map[String, String]
) extends Serializable

private[producer] case class PlannedInputSlice(
    index: Int,
    partitionValues: Map[String, String]
) extends Serializable {
  def diagnosticLabel: String =
    s"sliceIndex=$index partitionValues=${partitionValues.toSeq.sortBy(_._1).mkString("{", ", ", "}")}"
}

private[producer] case class SortedSliceRow(
    key: Array[Byte],
    value: Array[Byte]
)

private[producer] case class SortedSliceStream(
    slice: PlannedInputSlice,
    rows: Iterator[SortedSliceRow]
)

private[producer] object SortedSliceMerge {
  private val logger = LoggerFactory.getLogger(SortedSliceMerge.getClass)

  private case class Head(
      key: Array[Byte],
      value: Array[Byte],
      sliceIndex: Int,
      source: ValidatingSliceIterator
  )

  private implicit val headOrdering: Ordering[Head] =
    new Ordering[Head] {
      override def compare(left: Head, right: Head): Int = {
        val keyCompare = FileUtils.compareBytes(right.key, left.key)
        if (keyCompare != 0) keyCompare
        else right.sliceIndex.compare(left.sliceIndex)
      }
    }

  def merge(
      streams: Seq[SortedSliceStream],
      sourceTable: String,
      snapshotVersion: String,
      slotGroupId: Int,
      keyspace: Option[String] = None,
      numSlotGroups: Int = 0
  ): Iterator[(Array[Byte], Array[Byte])] = {
    val sources = streams.map { stream =>
      new ValidatingSliceIterator(
        stream.rows,
        stream.slice,
        sourceTable,
        snapshotVersion,
        slotGroupId,
        keyspace,
        numSlotGroups
      )
    }
    val heap = mutable.PriorityQueue.empty[Head]
    sources.foreach { source =>
      source.nextHead().foreach(heap.enqueue(_))
    }

    new Iterator[(Array[Byte], Array[Byte])] {
      override def hasNext: Boolean = heap.nonEmpty

      override def next(): (Array[Byte], Array[Byte]) = {
        if (!hasNext) throw new NoSuchElementException("No merged sorted-slice rows remain")

        val first = heap.dequeue()
        val key = first.key
        var winner = first
        val popped = mutable.ArrayBuffer(first)

        while (heap.nonEmpty && FileUtils.compareBytes(heap.head.key, key) == 0) {
          val next = heap.dequeue()
          popped += next
          if (next.sliceIndex < winner.sliceIndex) {
            winner = next
          }
        }

        popped.foreach { head =>
          head.source.nextHead().foreach(heap.enqueue(_))
        }

        (winner.key, winner.value)
      }
    }
  }

  private final class ValidatingSliceIterator(
      rows: Iterator[SortedSliceRow],
      slice: PlannedInputSlice,
      sourceTable: String,
      snapshotVersion: String,
      slotGroupId: Int,
      keyspace: Option[String],
      numSlotGroups: Int
  ) {
    private var previousKey: Array[Byte] = null
    private var pending: SortedSliceRow = null

    def nextHead(): Option[Head] = {
      val first = nextNonNullRow()
      if (first == null) {
        return None
      }

      validateAfterPrevious(first)
      var winner = first
      var duplicateCount = 0
      var valuesDiffer = false
      var next = nextNonNullRow()
      while (next != null) {
        val cmp = FileUtils.compareBytes(next.key, first.key)
        if (cmp < 0) {
          throw outOfOrderKey(next.key)
        } else if (cmp == 0) {
          duplicateCount += 1
          if (!valuesDiffer && !Arrays.equals(first.value, next.value)) {
            valuesDiffer = true
          }
          winner = next
          next = nextNonNullRow()
        } else {
          pending = next
          next = null
        }
      }

      if (valuesDiffer) {
        logger.error(
          "Sorted-slice input contains duplicate keys with different values; " +
            "keeping the last value in the slice stream: " +
            s"sourceTable=$sourceTable snapshot=$snapshotVersion ${slice.diagnosticLabel} " +
            s"slotGroupId=$slotGroupId duplicateRows=${duplicateCount + 1} " +
            s"firstValueSize=${first.value.length} keptValueSize=${winner.value.length} " +
            s"key=[${SstPartitionWriter.formatKeyForDiagnostics(first.key)}]"
        )
      }
      validateSlotGroup(winner)
      previousKey = winner.key
      Some(Head(winner.key, winner.value, slice.index, this))
    }

    private def nextNonNullRow(): SortedSliceRow = {
      if (pending != null) {
        val row = pending
        pending = null
        return row
      }

      while (rows.hasNext) {
        val row = rows.next()
        if (row.key != null && row.value != null) {
          return row
        }
        // Preserve the general writer's null-skip behavior.
      }
      null
    }

    private def validateAfterPrevious(row: SortedSliceRow): Unit = {
      if (previousKey != null && FileUtils.compareBytes(row.key, previousKey) <= 0) {
        throw outOfOrderKey(row.key)
      }
    }

    private def validateSlotGroup(row: SortedSliceRow): Unit = {
      keyspace.foreach { ks =>
        val computedSlotGroupId = BrrWriter.computeSlotGroupId(ks, numSlotGroups, row.key)
        if (computedSlotGroupId != slotGroupId) {
          throw new IllegalArgumentException(
            "Sorted-slice input contains a slot-group routing mismatch: " +
              s"sourceTable=$sourceTable snapshot=$snapshotVersion ${slice.diagnosticLabel} " +
              s"slotGroupId=$slotGroupId computedSlotGroupId=$computedSlotGroupId " +
              s"key=[${SstPartitionWriter.formatKeyForDiagnostics(row.key)}]"
          )
        }
      }
    }

    private def outOfOrderKey(key: Array[Byte]): IllegalArgumentException = {
      new IllegalArgumentException(
        "Sorted-slice input contains out-of-order keys: " +
          s"sourceTable=$sourceTable snapshot=$snapshotVersion ${slice.diagnosticLabel} " +
          s"slotGroupId=$slotGroupId key=[${SstPartitionWriter.formatKeyForDiagnostics(key)}]"
      )
    }
  }
}
