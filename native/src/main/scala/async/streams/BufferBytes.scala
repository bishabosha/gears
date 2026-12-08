package gears.async.streams

import java.nio.ByteBuffer

/** Bytes between arrays and buffers, as the platform moves them best: here, as its buffers do. */
private[async] object BufferBytes:

  /** The bytes between `source`'s position and its limit, copied, which leaves it at its limit. */
  def take(source: ByteBuffer): Array[Byte] =
    val values = new Array[Byte](source.remaining())
    source.get(values)
    values

  /** Puts `size` bytes of `values`, from `offset`, into `dest` at its position, which has room for them. */
  def put(values: Array[Byte], offset: Int, size: Int, dest: ByteBuffer): Unit = dest.put(values, offset, size): Unit
