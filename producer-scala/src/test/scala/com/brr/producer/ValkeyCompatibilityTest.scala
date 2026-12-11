package com.brr.producer

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import redis.clients.jedis.util.JedisClusterCRC16

import scala.util.Random

class ValkeyCompatibilityTest extends AnyFunSuite with Matchers {

  private def randomBytes(rng: Random, maxLenExclusive: Int): Array[Byte] = {
    val len = rng.nextInt(maxLenExclusive)
    val bytes = new Array[Byte](len)
    rng.nextBytes(bytes)
    bytes
  }

  test("crc16 matches Jedis for all 1-byte payloads") {
    for (b <- 0 to 255) {
      val key = Array(b.toByte)
      Crc16.crc16(key) shouldBe JedisClusterCRC16.getCRC16(key)
    }
  }

  test("crc16 matches Jedis for all 2-byte payloads") {
    for (b0 <- 0 to 255; b1 <- 0 to 255) {
      val key = Array(b0.toByte, b1.toByte)
      Crc16.crc16(key) shouldBe JedisClusterCRC16.getCRC16(key)
    }
  }

  test("crc16 matches Jedis for deterministic random payloads") {
    val rng = new Random(0x5eedL)
    for (_ <- 0 until 20000) {
      val key = randomBytes(rng, maxLenExclusive = 256)
      Crc16.crc16(key) shouldBe JedisClusterCRC16.getCRC16(key)
    }
  }

  test("hashSlot matches Jedis for deterministic random binary keys") {
    val rng = new Random(0xfeedL)
    for (_ <- 0 until 50000) {
      val key = randomBytes(rng, maxLenExclusive = 128)
      HashSlot.hashSlot(key) shouldBe JedisClusterCRC16.getSlot(key)
    }
  }

  test("routingKey + hashSlot matches Jedis slot for keyspace-prefixed keys") {
    val rng = new Random(0xbeefL)
    val keyspace = "users"
    for (_ <- 0 until 50000) {
      val rawKey = randomBytes(rng, maxLenExclusive = 128)
      val routing = HashSlot.routingKey(keyspace, rawKey)
      HashSlot.hashSlot(routing) shouldBe JedisClusterCRC16.getSlot(routing)
    }
  }

  test("hash tag extraction behavior matches Jedis slot semantics") {
    val cases = Seq(
      "plain-key",
      "{tag}",
      "{tag}:1",
      "{tag}:2",
      "prefix:{tag}:suffix",
      "{foo}bar{baz}",
      "{}",
      "{}suffix",
      "prefix{}suffix",
      "{",
      "}",
      "{{nested}}",
      "{foo",
      "foo}",
      "foo{bar",
      "foo{bar}baz"
    )

    for (key <- cases) {
      val bytes = key.getBytes("UTF-8")
      HashSlot.hashSlot(bytes) shouldBe JedisClusterCRC16.getSlot(bytes)
    }
  }

  test("compressed values are standalone zstd frames a magic-sniffing client can decode") {
    // Clients decide whether to decompress a
    // value by checking for the zstd frame magic; the producer must emit
    // exactly that framing, not RocksDB's size-prefixed block encoding.
    val compressor = new ValueCompressor()
    try {
      val rng = new Random(0xc0ffeeL)
      for (_ <- 0 until 200) {
        val raw = Array.fill[Byte](91 + rng.nextInt(2048))((rng.nextInt(4) + 'a').toByte)
        val stored = compressor.transform(raw)
        stored.take(4) shouldBe Array(0x28, 0xb5, 0x2f, 0xfd).map(_.toByte)
        com.github.luben.zstd.Zstd.decompress(stored, raw.length) shouldBe raw
      }
    } finally {
      compressor.close()
    }
  }
}
