package com.brr.producer

import org.apache.hadoop.hive.ql.udf.generic.GenericUDF
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory
import org.apache.hadoop.io.IntWritable
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class BrrSlotGroupIdTest extends AnyFunSuite with Matchers {

  private def newInitializedUdf(): BrrSlotGroupId = {
    val udf = new BrrSlotGroupId()
    udf.initialize(
      Array[ObjectInspector](
        PrimitiveObjectInspectorFactory.javaByteArrayObjectInspector,
        PrimitiveObjectInspectorFactory.javaStringObjectInspector,
        PrimitiveObjectInspectorFactory.javaIntObjectInspector
      )
    )
    udf
  }

  private def evaluate(udf: BrrSlotGroupId, key: Array[Byte], keyspace: String, numSlotGroups: Integer): Integer = {
    val deferred: Array[GenericUDF.DeferredObject] = Array(
      new GenericUDF.DeferredJavaObject(key),
      new GenericUDF.DeferredJavaObject(keyspace),
      new GenericUDF.DeferredJavaObject(numSlotGroups)
    )
    val result = udf.evaluate(deferred)
    if (result == null) null else Integer.valueOf(result.asInstanceOf[IntWritable].get())
  }

  test("UDF agrees with BrrWriter.computeSlotGroupId across multiple keyspaces") {
    val udf = newInitializedUdf()

    val rows = Seq(
      ("users", 64, "alice"),
      ("users", 64, "{tagged}:profile"),
      ("posts", 16, "post:42"),
      ("posts", 16, "")
    )
    val computed = rows.map { case (ks, n, raw) => evaluate(udf, raw.getBytes, ks, n) }
    val expected = rows.map { case (ks, n, raw) =>
      Integer.valueOf(BrrWriter.computeSlotGroupId(ks, n, raw.getBytes))
    }

    computed shouldBe expected
  }

  test("UDF returns null when any argument is null") {
    val udf = newInitializedUdf()

    evaluate(udf, null, "users", 64) shouldBe null
    evaluate(udf, "alice".getBytes, null, 64) shouldBe null
    evaluate(udf, "alice".getBytes, "users", null) shouldBe null
  }

  test("UDF rejects non-power-of-two num_slot_groups at row evaluation") {
    val udf = newInitializedUdf()

    an[IllegalArgumentException] shouldBe thrownBy {
      evaluate(udf, "alice".getBytes, "users", 6)
    }
  }

  test("initialize rejects wrong arity") {
    val udf = new BrrSlotGroupId()
    an[Exception] shouldBe thrownBy {
      udf.initialize(
        Array[ObjectInspector](
          PrimitiveObjectInspectorFactory.javaByteArrayObjectInspector,
          PrimitiveObjectInspectorFactory.javaStringObjectInspector
        )
      )
    }
  }

  test("initialize rejects wrong argument types") {
    val udf = new BrrSlotGroupId()
    an[Exception] shouldBe thrownBy {
      udf.initialize(
        Array[ObjectInspector](
          PrimitiveObjectInspectorFactory.javaStringObjectInspector,
          PrimitiveObjectInspectorFactory.javaStringObjectInspector,
          PrimitiveObjectInspectorFactory.javaIntObjectInspector
        )
      )
    }
  }
}
