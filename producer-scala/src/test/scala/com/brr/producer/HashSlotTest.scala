package com.brr.producer

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class HashSlotTest extends AnyFunSuite with Matchers {

  // ==========================================================================
  // extractHashTag tests
  // ==========================================================================

  test("extractHashTag: no hash tag returns full key") {
    HashSlot.extractHashTag("foo".getBytes) shouldBe "foo".getBytes
    HashSlot.extractHashTag("ns:user:123".getBytes) shouldBe "ns:user:123".getBytes
  }

  test("extractHashTag: extracts content between braces") {
    HashSlot.extractHashTag("{user}:123".getBytes) shouldBe "user".getBytes
    HashSlot.extractHashTag("ns:{user:123}:profile".getBytes) shouldBe "user:123".getBytes
  }

  test("extractHashTag: uses first hash tag only") {
    HashSlot.extractHashTag("{foo}bar{baz}".getBytes) shouldBe "foo".getBytes
  }

  test("extractHashTag: empty hash tag treated as no tag") {
    HashSlot.extractHashTag("{}foo".getBytes) shouldBe "{}foo".getBytes
    HashSlot.extractHashTag("foo{}bar".getBytes) shouldBe "foo{}bar".getBytes
  }

  test("extractHashTag: unclosed brace treated as no tag") {
    HashSlot.extractHashTag("{foo".getBytes) shouldBe "{foo".getBytes
  }

  // ==========================================================================
  // hashSlot tests (matching Rust brr-core)
  // ==========================================================================

  test("hashSlot: matches Valkey CLUSTER KEYSLOT") {
    // These values verified with redis-cli CLUSTER KEYSLOT <key>
    HashSlot.hashSlot("foo".getBytes) shouldBe 12182
    HashSlot.hashSlot("bar".getBytes) shouldBe 5061
    HashSlot.hashSlot("hello".getBytes) shouldBe 866
  }

  test("hashSlot: hash tags co-locate keys") {
    val slot1 = HashSlot.hashSlot("{user:123}:profile".getBytes)
    val slot2 = HashSlot.hashSlot("{user:123}:settings".getBytes)
    slot1 shouldBe slot2
  }

  test("hashSlot: result in valid range") {
    for (i <- 0 until 1000) {
      val key = s"key$i".getBytes
      val slot = HashSlot.hashSlot(key)
      slot should be >= 0
      slot should be < HashSlot.HASH_SLOT_COUNT
    }
  }

  // ==========================================================================
  // slotToGroup tests
  // ==========================================================================

  test("slotToGroup: single group gets all slots") {
    for (slot <- Seq(0, 100, 8191, 8192, 16383)) {
      HashSlot.slotToGroup(slot, 1) shouldBe 0
    }
  }

  test("slotToGroup: power-of-2 groups split evenly") {
    HashSlot.slotToGroup(0, 2) shouldBe 0
    HashSlot.slotToGroup(8191, 2) shouldBe 0
    HashSlot.slotToGroup(8192, 2) shouldBe 1
    HashSlot.slotToGroup(16383, 2) shouldBe 1

    HashSlot.slotToGroup(0, 4) shouldBe 0
    HashSlot.slotToGroup(4095, 4) shouldBe 0
    HashSlot.slotToGroup(4096, 4) shouldBe 1
    HashSlot.slotToGroup(8191, 4) shouldBe 1
    HashSlot.slotToGroup(8192, 4) shouldBe 2
    HashSlot.slotToGroup(12287, 4) shouldBe 2
    HashSlot.slotToGroup(12288, 4) shouldBe 3
    HashSlot.slotToGroup(16383, 4) shouldBe 3
  }

  test("slotToGroup: rejects non-power-of-2 groups") {
    an[IllegalArgumentException] should be thrownBy {
      HashSlot.slotToGroup(0, 3)
    }
    an[IllegalArgumentException] should be thrownBy {
      HashSlot.slotToGroup(0, 5)
    }
    an[IllegalArgumentException] should be thrownBy {
      HashSlot.slotToGroup(0, 100)
    }
  }

  test("slotToGroup: all slots map to valid groups") {
    for (numSlotGroups <- Seq(1, 2, 4, 8, 16, 64, 128)) {
      for (slot <- 0 until HashSlot.HASH_SLOT_COUNT) {
        val group = HashSlot.slotToGroup(slot, numSlotGroups)
        group should be >= 0
        group should be < numSlotGroups
      }
    }
  }

  // ==========================================================================
  // getGroupSlotRanges tests
  // ==========================================================================

  test("getGroupSlotRanges: power-of-2 groups") {
    HashSlot.getGroupSlotRanges(1) shouldBe Seq((0, 16383))
    HashSlot.getGroupSlotRanges(2) shouldBe Seq((0, 8191), (8192, 16383))
    HashSlot.getGroupSlotRanges(4) shouldBe Seq((0, 4095), (4096, 8191), (8192, 12287), (12288, 16383))
  }

  test("getGroupSlotRanges: rejects non-power-of-2 groups") {
    an[IllegalArgumentException] should be thrownBy {
      HashSlot.getGroupSlotRanges(3)
    }
    an[IllegalArgumentException] should be thrownBy {
      HashSlot.getGroupSlotRanges(100)
    }
  }

  test("getGroupSlotRanges: covers all slots for various counts") {
    for (n <- Seq(1, 2, 4, 8, 16, 64, 128, 1024, 16384)) {
      val ranges = HashSlot.getGroupSlotRanges(n)
      ranges should have length n
      ranges.head._1 shouldBe 0
      ranges.last._2 shouldBe 16383
      for (Seq(a, b) <- ranges.sliding(2).toSeq) {
        a._2 + 1 shouldBe b._1
      }
      val totalSlots = ranges.map { case (start, end) => end - start + 1 }.sum
      totalSlots shouldBe HashSlot.HASH_SLOT_COUNT
    }
  }

  test("getGroupSlotRanges: validates input") {
    an[IllegalArgumentException] should be thrownBy {
      HashSlot.getGroupSlotRanges(0)
    }
    an[IllegalArgumentException] should be thrownBy {
      HashSlot.getGroupSlotRanges(16385)
    }
    an[IllegalArgumentException] should be thrownBy {
      HashSlot.getGroupSlotRanges(7)
    }
  }

  // ==========================================================================
  // slotToGroup and getGroupSlotRanges consistency
  // ==========================================================================

  test("slotToGroup is consistent with getGroupSlotRanges") {
    for (n <- Seq(1, 2, 4, 8, 16, 64, 128)) {
      val ranges = HashSlot.getGroupSlotRanges(n)
      for ((groupIdx, (start, end)) <- ranges.zipWithIndex.map(x => (x._2, x._1))) {
        HashSlot.slotToGroup(start, n) shouldBe groupIdx
        HashSlot.slotToGroup(end, n) shouldBe groupIdx
      }
    }
  }

  test("slotToGroup matches ranges for all slots across various group counts") {
    for (numGroups <- Seq(1, 2, 4, 8, 16, 32, 64, 128, 256)) {
      val ranges = HashSlot.getGroupSlotRanges(numGroups)
      val groupBySlot = Array.fill[Int](HashSlot.HASH_SLOT_COUNT)(-1)

      for (groupId <- ranges.indices) {
        val (start, end) = ranges(groupId)
        for (slot <- start to end) {
          groupBySlot(slot) = groupId
        }
      }

      for (slot <- 0 until HashSlot.HASH_SLOT_COUNT) {
        groupBySlot(slot) should not be -1
        HashSlot.slotToGroup(slot, numGroups) shouldBe groupBySlot(slot)
      }
    }
  }

  // ==========================================================================
  // slotGroupName tests
  // ==========================================================================

  test("slotGroupName: formats with 5-digit zero padding") {
    HashSlot.slotGroupName(0, 16383) shouldBe "00000_16383"
    HashSlot.slotGroupName(0, 4095) shouldBe "00000_04095"
    HashSlot.slotGroupName(4096, 8191) shouldBe "04096_08191"
    HashSlot.slotGroupName(12288, 16383) shouldBe "12288_16383"
    HashSlot.slotGroupName(0, 255) shouldBe "00000_00255"
    HashSlot.slotGroupName(16128, 16383) shouldBe "16128_16383"
  }

  // ==========================================================================
  // slotGroupNameForSlot tests
  // ==========================================================================

  test("slotGroupNameForSlot: various group counts") {
    HashSlot.slotGroupNameForSlot(0, 1) shouldBe "00000_16383"
    HashSlot.slotGroupNameForSlot(8191, 1) shouldBe "00000_16383"
    HashSlot.slotGroupNameForSlot(16383, 1) shouldBe "00000_16383"

    HashSlot.slotGroupNameForSlot(0, 2) shouldBe "00000_08191"
    HashSlot.slotGroupNameForSlot(8191, 2) shouldBe "00000_08191"
    HashSlot.slotGroupNameForSlot(8192, 2) shouldBe "08192_16383"
    HashSlot.slotGroupNameForSlot(16383, 2) shouldBe "08192_16383"

    HashSlot.slotGroupNameForSlot(0, 4) shouldBe "00000_04095"
    HashSlot.slotGroupNameForSlot(4095, 4) shouldBe "00000_04095"
    HashSlot.slotGroupNameForSlot(4096, 4) shouldBe "04096_08191"
    HashSlot.slotGroupNameForSlot(8192, 4) shouldBe "08192_12287"
    HashSlot.slotGroupNameForSlot(12288, 4) shouldBe "12288_16383"
    HashSlot.slotGroupNameForSlot(16383, 4) shouldBe "12288_16383"

    an[IllegalArgumentException] should be thrownBy {
      HashSlot.slotGroupNameForSlot(5461, 3) // non-power-of-2 rejected
    }
  }
}
