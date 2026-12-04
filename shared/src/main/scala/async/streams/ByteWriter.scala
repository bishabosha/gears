package gears.async.streams

import gears.async.Async

import java.nio.ByteBuffer

/** A sink written as a protocol is written: a number of so many bytes, a line of text, a header and then its payload,
  * each a small write of its own, which go to the sink together. What is written is kept here until there is a buffer's
  * worth of it, or until `flush`, which is what sends it: a message is not on its way until it is flushed.
  *
  * What is flushed goes to the sink as one write, so that where several futures write to one sink, each with a writer
  * of its own, a message that is flushed whole, and is no larger than the writer's capacity, goes out whole. The writer
  * itself is one future's at a time.
  *
  * Numbers are in network order, the highest byte first.
  *
  * A write fails as the sink's does, when it has to send, and so may `flush`: nothing written since the last flush that
  * succeeded can be taken to have gone.
  *
  * @param capacity
  *   how many bytes it keeps before sending them. A chunk of that many or more is not kept at all: it is sent as it is,
  *   after what was written before it.
  */
final class ByteWriter(sink: ByteSink, val capacity: Int = 8192):
  require(capacity >= 8, s"A writer keeps a number at least: $capacity")

  private val buf = new Array[Byte](capacity)
  private var size = 0
  // The same view each time: a sink keeps what it needs to write from a buffer for as long as it is the same one.
  private val view = ByteBuffer.wrap(buf)

  /** How many bytes are kept, written and not yet sent. */
  def buffered: Int = size

  /** Sends what has been written and not yet sent, as one write, and returns once the sink has taken it. */
  def flush()(using Async): Unit =
    if size > 0 then
      view.clear().limit(size)
      size = 0
      sink.writeBuffer(view)

  /** Room for `count` bytes, which is no more than the capacity: what is kept is sent first if it must be. */
  private def room(count: Int)(using Async): Unit =
    if capacity - size < count then flush()

  /** One byte: the lowest eight bits of `value`. */
  def writeU8(value: Int)(using Async): Unit =
    room(1)
    buf(size) = value.toByte
    size += 1

  /** Two bytes: the lowest sixteen bits of `value`. */
  def writeU16(value: Int)(using Async): Unit =
    room(2)
    buf(size) = (value >>> 8).toByte
    buf(size + 1) = value.toByte
    size += 2

  /** Three bytes: the lowest twenty-four bits of `value`, as the length of an HTTP/2 frame is written. */
  def writeU24(value: Int)(using Async): Unit =
    room(3)
    buf(size) = (value >>> 16).toByte
    buf(size + 1) = (value >>> 8).toByte
    buf(size + 2) = value.toByte
    size += 3

  /** Four bytes. */
  def writeInt(value: Int)(using Async): Unit =
    room(4)
    buf(size) = (value >>> 24).toByte
    buf(size + 1) = (value >>> 16).toByte
    buf(size + 2) = (value >>> 8).toByte
    buf(size + 3) = value.toByte
    size += 4

  /** Eight bytes. */
  def writeLong(value: Long)(using Async): Unit =
    room(8)
    var i = 0
    while i < 8 do
      buf(size + i) = (value >>> (56 - 8 * i)).toByte
      i += 1
    size += 8

  /** `count` bytes of `bytes`, from `offset`. */
  def write(bytes: Array[Byte], offset: Int, count: Int)(using Async): Unit =
    if count >= capacity then
      flush()
      sink.write(ByteChunk.wrap(java.util.Arrays.copyOfRange(bytes, offset, offset + count)))
    else
      room(count)
      System.arraycopy(bytes, offset, buf, size, count)
      size += count

  def write(bytes: Array[Byte])(using Async): Unit = write(bytes, 0, bytes.length)

  /** All of `bytes`: kept with what else is written if they are few, and sent as they are, after it, if they are many.
    */
  def write(bytes: Chunk[Byte])(using Async): Unit =
    val count = bytes.size
    if count >= capacity then
      flush()
      sink.write(bytes)
    else if count > 0 then
      room(count)
      bytes.copyToArray(buf, size)
      size += count

  /** `text` a byte to a character, each character's lowest eight bits: for text that is ASCII, or Latin-1, as the lines
    * of HTTP's headers are, which this writes without making anything of them first.
    */
  def writeLatin1(text: String)(using Async): Unit =
    var i = 0
    while i < text.length do
      if size == capacity then flush()
      // As many as there is room for, between one look at the room and the next.
      val count = math.min(text.length - i, capacity - size)
      var j = 0
      while j < count do
        buf(size + j) = text.charAt(i + j).toByte
        j += 1
      size += count
      i += count
