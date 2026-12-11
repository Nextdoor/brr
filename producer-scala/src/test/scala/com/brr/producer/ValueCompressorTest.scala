package com.brr.producer

import com.github.luben.zstd.Zstd
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.util.Random

class ValueCompressorTest extends AnyFunSuite with Matchers {

  private def compressible(len: Int): Array[Byte] = Array.fill[Byte](len)('a'.toByte)

  private def incompressible(len: Int, seed: Long): Array[Byte] = {
    val bytes = new Array[Byte](len)
    new Random(seed).nextBytes(bytes)
    bytes
  }

  private def withCompressor[T](f: ValueCompressor => T): T = {
    val compressor = new ValueCompressor()
    try f(compressor)
    finally compressor.close()
  }

  test("create returns null when compressValues is off, leaving the write path unchanged") {
    val config = WriterConfig("ks", "v1", "file:///tmp/unused", 1024L, 64, "none")
    ValueCompressor.create(config) shouldBe null
    val enabled = ValueCompressor.create(config.copy(compressValues = true))
    try enabled should not be null
    finally enabled.close()
  }

  test("a compressible value at the 90-byte floor is stored raw") {
    withCompressor { c =>
      val raw = compressible(ValueCompressor.CompressFloorBytes)
      c.transform(raw) should be theSameInstanceAs raw
    }
  }

  test("a compressible value one byte over the floor is stored as a standalone zstd frame") {
    withCompressor { c =>
      val raw = compressible(ValueCompressor.CompressFloorBytes + 1)
      val stored = c.transform(raw)
      stored.length should be < raw.length
      stored.take(4) shouldBe ValueCompressor.ZstdMagic
      Zstd.decompress(stored, raw.length) shouldBe raw
    }
  }

  test("an incompressible value over the floor is stored raw") {
    withCompressor { c =>
      val raw = incompressible(ValueCompressor.CompressFloorBytes + 1, seed = 42L)
      c.transform(raw) should be theSameInstanceAs raw
    }
  }

  test("large compressible values round-trip through a magic-sniffing client") {
    withCompressor { c =>
      val raw = ("""{"user_id":12345,"score":0.5,"tags":["a","b","c"]}""" * 50).getBytes("UTF-8")
      val stored = c.transform(raw)
      stored.take(4) shouldBe ValueCompressor.ZstdMagic
      Zstd.decompress(stored, raw.length) shouldBe raw
    }
  }

  test("compression is deterministic for identical input") {
    val raw = compressible(4096)
    val first = withCompressor(_.transform(raw))
    val second = withCompressor(_.transform(raw))
    first shouldBe second
  }

  test("a shared compressor handles many values across the floor boundary") {
    withCompressor { c =>
      (1 to 300).foreach { len =>
        val raw = compressible(len)
        val stored = c.transform(raw)
        if (len <= ValueCompressor.CompressFloorBytes) {
          stored shouldBe raw
        } else {
          Zstd.decompress(stored, raw.length) shouldBe raw
        }
      }
    }
  }
}
