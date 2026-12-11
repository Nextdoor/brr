package com.brr.producer

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class Crc16Test extends AnyFunSuite with Matchers {

  test("empty input returns 0") {
    Crc16.crc16(Array.empty[Byte]) shouldBe 0
  }

  test("single byte") {
    // Valkey CRC16 of single byte 0x00
    Crc16.crc16(Array(0.toByte)) shouldBe 0x0000
    // Valkey CRC16 of single byte 0x01
    Crc16.crc16(Array(1.toByte)) shouldBe 0x1021
  }

  test("known test vectors matching brr-protocol") {
    // Full CRC16 values (not just slot modulo) to catch table regressions.
    Crc16.crc16("foo".getBytes("UTF-8")) shouldBe 44950
    Crc16.crc16("bar".getBytes("UTF-8")) shouldBe 37829
    Crc16.crc16("hello".getBytes("UTF-8")) shouldBe 50018
    Crc16.crc16("jf".getBytes("UTF-8")) shouldBe 59521
  }

  test("matches Valkey slot computation") {
    // The slot is CRC16(key) % 16384
    // foo -> slot 12182, so CRC16 % 16384 = 12182
    Crc16.crc16("foo".getBytes("UTF-8")) % 16384 shouldBe 12182
    Crc16.crc16("bar".getBytes("UTF-8")) % 16384 shouldBe 5061
    Crc16.crc16("hello".getBytes("UTF-8")) % 16384 shouldBe 866
  }

  test("result is always 16-bit") {
    // Test with various inputs to ensure result is always in [0, 65535]
    val testInputs = Seq(
      Array.empty[Byte],
      "a".getBytes,
      "test".getBytes,
      "longer test string".getBytes,
      Array.fill(1000)(42.toByte)
    )

    for (input <- testInputs) {
      val result = Crc16.crc16(input)
      result should be >= 0
      result should be < 65536
    }
  }

  test("deterministic") {
    val input = "deterministic test".getBytes("UTF-8")
    val result1 = Crc16.crc16(input)
    val result2 = Crc16.crc16(input)
    result1 shouldBe result2
  }

  test("different inputs produce different results") {
    val crc1 = Crc16.crc16("input1".getBytes("UTF-8"))
    val crc2 = Crc16.crc16("input2".getBytes("UTF-8"))
    crc1 should not be crc2
  }
}
