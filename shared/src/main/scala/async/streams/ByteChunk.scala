package gears.async.streams

import java.nio.ByteBuffer

import language.experimental.captureChecking

/** Chunks of bytes to and from where bytes are otherwise kept: arrays and buffers. */
object ByteChunk:

  /** A chunk of these bytes. The array is the chunk's from here on: it is not copied, and must not be written again. */
  def wrap(values: Array[Byte]): Chunk[Byte] = new Chunk.Bytes(values, 0, values.length)

  /** A chunk of the bytes between `source`'s position and its limit, copied, which leaves it at its limit. */
  def fromBuffer(source: ByteBuffer^): Chunk[Byte] =
    val values = new Array[Byte](source.remaining())
    source.get(values)
    wrap(values)

  /** Puts `bytes` into `dest` at its position, which must have room for them (`remaining`): from whatever arrays the
    * chunk is made of, straight into the buffer.
    */
  def copyToBuffer(bytes: Chunk[Byte], dest: ByteBuffer^): Unit =
    bytes.foreachLeaf:
      case leaf: Chunk.Bytes => leaf.putTo(dest)
      case leaf              =>
        var i = 0
        while i < leaf.size do
          dest.put(leaf.at(i))
          i += 1
