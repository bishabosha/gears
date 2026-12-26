package gears.async.streams

import language.experimental.captureChecking

/** Fixed-width binary values as chunks of bytes, big-endian. */
object Binary:

  /** The four bytes of `value`: what `decodeInt` reads. */
  def encodeInt(value: Int): Chunk[Byte] =
    ByteChunk.wrap(Array((value >>> 24).toByte, (value >>> 16).toByte, (value >>> 8).toByte, value.toByte))

  /** The `Int` in the four bytes of `bytes` from `index` on. Fails with an `IndexOutOfBoundsException` if there are not
    * four.
    */
  def decodeInt(bytes: Chunk[Byte], index: Int = 0): Int =
    (bytes(index) & 0xff) << 24 | (bytes(index + 1) & 0xff) << 16 | (bytes(index + 2) & 0xff) << 8 |
      (bytes(index + 3) & 0xff)
