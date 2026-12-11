package com.brr.producer

/**
 * Hash slot computation matching brr server exactly.
 *
 * Implements Valkey-compatible hash slot computation with hash tag support.
 */
object HashSlot {

  /** Number of hash slots (Valkey cluster standard) */
  val HASH_SLOT_COUNT: Int = 16384

  /**
   * Validate that numSlotGroups is in range and a power of two.
   *
   * @param numSlotGroups Number of slot groups to validate
   */
  private[producer] def requireValidSlotGroupCount(numSlotGroups: Int): Unit = {
    require(numSlotGroups >= 1 && numSlotGroups <= HASH_SLOT_COUNT,
      s"numSlotGroups must be in [1, $HASH_SLOT_COUNT], got $numSlotGroups")
    require((numSlotGroups & (numSlotGroups - 1)) == 0,
      s"numSlotGroups must be a power of 2, got $numSlotGroups")
  }

  /**
   * Constructs the routing key used for hash slot computation.
   *
   * The routing key is `{keyspace}:{key}`. This prefix is used ONLY for
   * determining which slot group a key belongs to - it is NOT stored in the SST files.
   *
   * @param keyspace The keyspace name
   * @param key The raw key bytes
   * @return The routing key bytes
   */
  def routingKey(keyspace: String, key: Array[Byte]): Array[Byte] = {
    (keyspace + ":").getBytes("UTF-8") ++ key
  }

  /**
   * Extracts the hash tag from a key, if present.
   *
   * Per Valkey spec: if the key contains `{...}` with non-empty content,
   * only the content between the first `{` and first `}` is used for hashing.
   *
   * @param key The full key bytes
   * @return The portion of the key to hash (either the hash tag content or full key)
   */
  def extractHashTag(key: Array[Byte]): Array[Byte] = {
    val openBrace = '{'.toByte
    val closeBrace = '}'.toByte

    // Find first '{'
    var start = -1
    var i = 0
    while (i < key.length && start == -1) {
      if (key(i) == openBrace) {
        start = i
      }
      i += 1
    }

    if (start == -1) {
      return key // No opening brace
    }

    // Find first '}' after '{'
    var end = -1
    i = start + 1
    while (i < key.length && end == -1) {
      if (key(i) == closeBrace) {
        end = i
      }
      i += 1
    }

    if (end == -1 || end == start + 1) {
      return key // No closing brace, or empty hash tag
    }

    // Return the content between braces
    key.slice(start + 1, end)
  }

  /**
   * Computes the hash slot for a key.
   *
   * Uses CRC-16/XMODEM with hash tag support.
   *
   * @param key The key bytes
   * @return Slot number in range [0, 16384)
   */
  def hashSlot(key: Array[Byte]): Int = {
    val hashPortion = extractHashTag(key)
    Crc16.crc16(hashPortion) % HASH_SLOT_COUNT
  }

  /**
   * Map a hash slot to a slot group ID.
   *
   * Divides the 16384 hash slots using floor division with the last group
   * absorbing remainder slots. This matches the Rust server's slot-group
   * geometry (`slot_to_group` / `get_slot_group_ranges`) exactly, so producer
   * and server agree on which hash slots belong to each slot group. (How slot
   * groups are then assigned to shards is a separate, server-only concern and
   * does not affect producer output.)
   *
   * @param slot Hash slot number (0-16383)
   * @param numSlotGroups Total number of slot groups (1-16384)
   * @return Slot group ID (0 to numSlotGroups-1)
   */
  def slotToGroup(slot: Int, numSlotGroups: Int): Int = {
    requireValidSlotGroupCount(numSlotGroups)
    require(slot >= 0 && slot < HASH_SLOT_COUNT,
      s"slot must be in [0, $HASH_SLOT_COUNT), got $slot")
    val slotsPerGroup = HASH_SLOT_COUNT / numSlotGroups
    math.min(slot / slotsPerGroup, numSlotGroups - 1)
  }

  /**
   * Get the slot ranges for each slot group.
   *
   * Uses floor division with the last group absorbing remainder slots,
   * matching the Rust server's slot-group geometry (`get_slot_group_ranges`).
   *
   * @param numSlotGroups Total number of slot groups
   * @return Sequence of (slotStart, slotEnd) tuples, where both bounds are inclusive
   */
  def getGroupSlotRanges(numSlotGroups: Int): Seq[(Int, Int)] = {
    requireValidSlotGroupCount(numSlotGroups)

    val slotsPerGroup = HASH_SLOT_COUNT / numSlotGroups

    (0 until numSlotGroups).map { i =>
      val start = i * slotsPerGroup
      val end = if (i == numSlotGroups - 1) {
        HASH_SLOT_COUNT - 1
      } else {
        (i + 1) * slotsPerGroup - 1
      }
      (start, end)
    }
  }

  /**
   * Returns the canonical range-based name for a slot group.
   *
   * The name is two 5-digit zero-padded integers separated by an underscore,
   * representing the inclusive start and inclusive end of the slot range.
   * For example: "00000_00255", "00256_00511".
   *
   * @param start Inclusive start slot
   * @param end Inclusive end slot
   * @return The canonical slot group name
   */
  def slotGroupName(start: Int, end: Int): String = {
    f"${start}%05d_${end}%05d"
  }

  /**
   * Computes the canonical slot group name for a given group ID.
   *
   * @param groupId Slot group ID (0 to numSlotGroups-1)
   * @param numSlotGroups Total number of slot groups (1-16384)
   * @return The canonical slot group name (e.g., "00000_04095")
   */
  def slotGroupNameForGroupId(groupId: Int, numSlotGroups: Int): String = {
    requireValidSlotGroupCount(numSlotGroups)
    require(groupId >= 0 && groupId < numSlotGroups,
      s"groupId must be in [0, $numSlotGroups), got $groupId")
    val slotsPerGroup = HASH_SLOT_COUNT / numSlotGroups
    val start = groupId * slotsPerGroup
    val end = if (groupId == numSlotGroups - 1) {
      HASH_SLOT_COUNT - 1
    } else {
      (groupId + 1) * slotsPerGroup - 1
    }
    slotGroupName(start, end)
  }

  /**
   * Computes the canonical slot group name for a given slot.
   *
   * @param slot Hash slot number (0-16383)
   * @param numSlotGroups Total number of slot groups (1-16384)
   * @return The canonical slot group name (e.g., "00000_04095")
   */
  def slotGroupNameForSlot(slot: Int, numSlotGroups: Int): String = {
    val groupId = slotToGroup(slot, numSlotGroups)
    val slotsPerGroup = HASH_SLOT_COUNT / numSlotGroups
    val start = groupId * slotsPerGroup
    val end = if (groupId == numSlotGroups - 1) {
      HASH_SLOT_COUNT - 1
    } else {
      (groupId + 1) * slotsPerGroup - 1
    }
    slotGroupName(start, end)
  }
}
