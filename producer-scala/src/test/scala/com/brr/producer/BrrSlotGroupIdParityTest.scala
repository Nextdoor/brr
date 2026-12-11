package com.brr.producer

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Cross-language parity oracle. Pinned `(keyspace, key, numSlotGroups)`
 * inputs map to hard-coded `(slot, slotGroupId)` outputs derived from an
 * external oracle: `redis-cli CLUSTER KEYSLOT <hash-tag>` for the slot,
 * then `min(slot / (16384 / n), n - 1)` for the group. The expected
 * values do NOT reuse `HashSlot.hashSlot` / `HashSlot.slotToGroup`, so a
 * regression in either function fails this test even if both sides of
 * the assertion would otherwise drift together.
 *
 * The Rust counterpart `cross_language_parity_corpus` in
 * `crates/brr-storage/src/keyspace_store/slot_validation.rs` uses the
 * same corpus and must produce identical outputs — drift between Rust
 * and Scala here is the canonical bug class slot-routing validation
 * defends against. Update both files in lockstep, never one without
 * the other.
 */
class BrrSlotGroupIdParityTest extends AnyFunSuite with Matchers {

  // (keyspace, storage_key bytes, numSlotGroups, expectedSlot, expectedGroupId)
  private val corpus: Seq[(String, Array[Byte], Int, Int, Int)] = Seq(
    // Plain ASCII key, single group → always 0.
    ("users", "alice".getBytes, 1, 6929, 0),
    // Plain ASCII key with 64 groups: 6929 / 256 = 27.
    ("users", "alice".getBytes, 64, 6929, 27),
    // Hash-tag in storage key: slot is computed over "user42" only,
    // so `:profile` and `:settings` collapse to the same group.
    // 14710 / 1024 = 14.
    ("posts", "{user42}:profile".getBytes, 16, 14710, 14),
    ("posts", "{user42}:settings".getBytes, 16, 14710, 14),
    // Empty storage_key still hashes "posts:" (no hash tag → whole key).
    // 11979 / 4096 = 2.
    ("posts", Array.emptyByteArray, 4, 11979, 2),
    // Hash-tag in keyspace name collapses every key in that keyspace to
    // a single slot (hashes "vk"). 16178 / 64 = 252.
    ("{vk}", "a".getBytes, 256, 16178, 252),
    ("{vk}", "b".getBytes, 256, 16178, 252),
    // Non-UTF-8 binary bytes are valid keys. 12351 / 2048 = 6.
    ("ks", Array[Byte](0x00.toByte, 0xff.toByte, 0x80.toByte, 'k'.toByte), 8, 12351, 6)
  )

  test("hashSlot agrees with redis-cli CLUSTER KEYSLOT for the parity corpus") {
    for ((ks, key, _, expectedSlot, _) <- corpus) {
      val routing = HashSlot.routingKey(ks, key)
      val slot = HashSlot.hashSlot(routing)
      withClue(s"slot drift: ks=$ks key=${key.toSeq} ") {
        slot shouldBe expectedSlot
      }
    }
  }

  test("computeSlotGroupId agrees with hand-derived group ids for the parity corpus") {
    for ((ks, key, n, _, expectedGroup) <- corpus) {
      val group = BrrWriter.computeSlotGroupId(ks, n, key)
      withClue(s"group drift: ks=$ks key=${key.toSeq} n=$n ") {
        group shouldBe expectedGroup
      }
    }
  }
}
