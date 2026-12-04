package gears.async.streams

import java.nio.ByteBuffer

/** Chunks of bytes to and from where bytes are otherwise kept: arrays and buffers. */
object ByteChunk:

  /** A chunk of these bytes. The array is the chunk's from here on: it is not copied, and must not be written again. */
  def wrap(values: Array[Byte]): Chunk[Byte] = new Chunk.Bytes(values, 0, values.length)

  /** A chunk of the bytes between `source`'s position and its limit, copied, which leaves it at its limit. */
  def fromBuffer(source: ByteBuffer): Chunk[Byte] = wrap(BufferBytes.take(source))

  /** Puts `bytes` into `dest` at its position, which must have room for them (`remaining`): from whatever arrays the
    * chunk is made of, straight into the buffer.
    */
  def copyToBuffer(bytes: Chunk[Byte], dest: ByteBuffer): Unit =
    bytes.foreachLeaf:
      case leaf: Chunk.Bytes => leaf.putTo(dest)
      case leaf              =>
        var i = 0
        while i < leaf.size do
          dest.put(leaf.at(i))
          i += 1

  /** `bytes` masked as WebSocket masks a frame's payload (RFC 6455 §5.3), which is also how they are unmasked: each
    * exclusive-or'd with a byte of `key`, its four taken in turn from the highest, as the key is written in a frame.
    * `phase` is how many bytes of the payload came before these, for a payload masked in pieces.
    */
  def masked(bytes: Chunk[Byte], key: Int, phase: Long = 0): Chunk[Byte] =
    val values = bytes.toArray
    var i = 0
    var at = (phase & 3).toInt
    while i < values.length do
      values(i) = (values(i) ^ (key >>> (24 - 8 * at))).toByte
      at = (at + 1) & 3
      i += 1
    wrap(values)
