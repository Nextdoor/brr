package com.brr.producer

import org.apache.hadoop.hive.ql.exec.{Description, UDFArgumentLengthException, UDFArgumentTypeException}
import org.apache.hadoop.hive.ql.udf.generic.GenericUDF
import org.apache.hadoop.hive.serde2.objectinspector.{ObjectInspector, PrimitiveObjectInspector}
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector.PrimitiveCategory
import org.apache.hadoop.hive.serde2.objectinspector.primitive.{
  BinaryObjectInspector,
  IntObjectInspector,
  PrimitiveObjectInspectorFactory,
  StringObjectInspector
}
import org.apache.hadoop.io.IntWritable

/**
 * Hive GenericUDF that returns the canonical brr slot-group id for a row.
 *
 * Register on a Spark session with:
 *   CREATE OR REPLACE TEMPORARY FUNCTION brr_slot_group_id
 *     AS 'com.brr.producer.BrrSlotGroupId';
 *
 * Or persist it in a Unity Catalog schema (directly callable from a SQL cell
 * with no per-session bootstrap):
 *   CREATE OR REPLACE FUNCTION my_schema.brr_slot_group_id
 *     AS 'com.brr.producer.BrrSlotGroupId'
 *     USING JAR 's3://.../brr-producer-...jar';
 *
 * The hashing logic lives in HashSlot / BrrWriter.computeSlotGroupId — this
 * class is a thin Hive UDF wrapper. Keeping the canonical implementation in
 * one place ensures producer-emitted SSTs and run-slice partitions agree on
 * slot-group assignment by construction.
 *
 * Signature: brr_slot_group_id(key BINARY, keyspace STRING, num_slot_groups INT) -> INT
 *
 *   - returns the slot-group id (an integer in [0, num_slot_groups)),
 *     not the directory-style name like "00000_00255";
 *   - rows with any null argument map to null;
 *   - num_slot_groups is validated per row (must be a power of two in
 *     [1, HASH_SLOT_COUNT]); a bad value throws IllegalArgumentException
 *     wrapped by Spark mid-job.
 */
@Description(
  name = "brr_slot_group_id",
  value =
    "_FUNC_(key, keyspace, num_slot_groups) - returns the canonical brr slot-group id (int in [0, num_slot_groups)).",
  extended =
    "Delegates to com.brr.producer.HashSlot / BrrWriter.computeSlotGroupId so producer-emitted SSTs and run-slice partitions agree on slot-group assignment by construction."
)
class BrrSlotGroupId extends GenericUDF {

  @transient private var keyOI: BinaryObjectInspector = _
  @transient private var keyspaceOI: StringObjectInspector = _
  @transient private var numSlotGroupsOI: IntObjectInspector = _
  @transient private val result = new IntWritable()

  override def initialize(args: Array[ObjectInspector]): ObjectInspector = {
    if (args.length != 3) {
      throw new UDFArgumentLengthException(
        s"brr_slot_group_id requires 3 arguments (key BINARY, keyspace STRING, num_slot_groups INT); got ${args.length}"
      )
    }
    keyOI = expectPrimitive(args, 0, PrimitiveCategory.BINARY).asInstanceOf[BinaryObjectInspector]
    keyspaceOI = expectPrimitive(args, 1, PrimitiveCategory.STRING).asInstanceOf[StringObjectInspector]
    numSlotGroupsOI = expectPrimitive(args, 2, PrimitiveCategory.INT).asInstanceOf[IntObjectInspector]
    PrimitiveObjectInspectorFactory.writableIntObjectInspector
  }

  private def expectPrimitive(
      args: Array[ObjectInspector],
      idx: Int,
      expected: PrimitiveCategory
  ): PrimitiveObjectInspector = {
    val oi = args(idx)
    if (oi.getCategory != ObjectInspector.Category.PRIMITIVE) {
      throw new UDFArgumentTypeException(idx, s"expected primitive $expected, got ${oi.getTypeName}")
    }
    val poi = oi.asInstanceOf[PrimitiveObjectInspector]
    if (poi.getPrimitiveCategory != expected) {
      throw new UDFArgumentTypeException(idx, s"expected $expected, got ${poi.getPrimitiveCategory}")
    }
    poi
  }

  override def evaluate(args: Array[GenericUDF.DeferredObject]): AnyRef = {
    val keyObj = args(0).get()
    val keyspaceObj = args(1).get()
    val numSlotGroupsObj = args(2).get()
    if (keyObj == null || keyspaceObj == null || numSlotGroupsObj == null) {
      return null
    }
    val keyBytes = keyOI.getPrimitiveJavaObject(keyObj)
    val keyspace = keyspaceOI.getPrimitiveJavaObject(keyspaceObj)
    val numSlotGroups = numSlotGroupsOI.get(numSlotGroupsObj)
    HashSlot.requireValidSlotGroupCount(numSlotGroups)
    result.set(BrrWriter.computeSlotGroupId(keyspace, numSlotGroups, keyBytes))
    result
  }

  override def getDisplayString(args: Array[String]): String =
    s"brr_slot_group_id(${args.mkString(", ")})"
}
