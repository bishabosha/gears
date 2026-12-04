package gears.async.tls

import gears.async.streams.BufferBytes

import scala.scalajs.js.typedarray.Uint8Array

/** `BufferBytes`, which is the core's: how bytes cross between WebAssembly's arrays and JavaScript's memory. */
class NodeBytesSuite extends munit.FunSuite:

  test("bytes cross to Node and back unchanged, whatever their count and values") {
    // Around the 32 that cross at a call one way, and the odd and even counts that matter the other.
    for size <- List(0, 1, 2, 3, 4, 5, 31, 32, 33, 63, 64, 65, 255, 256, 257, 16383, 16384, 16385, 100_001) do
      val bytes = Array.tabulate[Byte](size)(i => (i * 131 + (i >>> 8) * 7 + size).toByte)
      val there = BufferBytes.chunkOf(bytes, 0, bytes.length)
      assertEquals(there.length, size)
      for i <- 0 until size by math.max(1, size / 97) do assertEquals(there(i).toByte, bytes(i), s"$size at $i")
      if size > 0 then assertEquals(there(size - 1).toByte, bytes(size - 1))
      assert(java.util.Arrays.equals(BufferBytes.take(there), bytes), s"size $size")
  }

  test("every pair of byte values comes from Node as it was, and a piece of a larger chunk is that piece") {
    // Every two bytes are a character of a string on the way: all 65536 of them, the halves of surrogates too.
    val all = Array.tabulate[Byte](2 * 65536)(i => if i % 2 == 0 then (i >> 1).toByte else (i >> 9).toByte)
    val there = BufferBytes.chunkOf(all, 0, all.length)
    assert(java.util.Arrays.equals(BufferBytes.take(there), all))
    val piece = there.subarray(3, 1000) // an odd offset, and an odd count
    assert(java.util.Arrays.equals(BufferBytes.take(piece), all.slice(3, 1000)))
  }
