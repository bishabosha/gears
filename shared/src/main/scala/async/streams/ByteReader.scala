package gears.async.streams

import gears.async.Async

import java.io.EOFException
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.Charset
import java.nio.charset.StandardCharsets

/** What was asked for is longer than what was allowed for it: a line with no end in sight, say. */
final class ByteLimitException(message: String) extends IOException(message)

/** A source read as a protocol is read: so many bytes exactly, a number of so many bytes, a line, whatever the pieces
  * the bytes happen to arrive in. It keeps what it has read of the source and not yet given, so it is the only reader
  * its source has from the moment it is made, and it is the source to hand on where the protocol changes, as from
  * HTTP's headers to a body or to WebSocket's frames: what arrived behind the one is the start of the other.
  *
  * A read that wants more than the source has left before its end fails with an `EOFException`, the bytes it had taken
  * lost: there is nothing to do with the start of a message whose rest is not coming. Only a read at the very end, with
  * nothing before it, says so in what it returns, where that is said.
  *
  * Numbers are in network order, the highest byte first.
  *
  * One future's at a time: a protocol is read in order.
  *
  * @param capacity
  *   how many bytes it keeps to begin with. It keeps more when it must, to hold what the source gave at once, or the
  *   longest line it is asked for.
  */
final class ByteReader(source: ByteSource, capacity: Int = 8192) extends ByteSource:
  require(capacity > 0, s"A reader keeps something: $capacity")

  // What was read of the source and not yet given: `buf` from `pos` to `end`.
  private var buf = new Array[Byte](capacity)
  private var pos = 0
  private var end = 0

  /** How many bytes are here already, to be read without waiting. */
  def buffered: Int = end - pos

  /** Room for `more` bytes behind those kept, which are moved to the front, or to a larger array, if they must be. */
  private def room(more: Int): Unit =
    if buf.length - end < more then
      val kept = end - pos
      if buf.length - kept >= more then System.arraycopy(buf, pos, buf, 0, kept)
      else
        val larger = new Array[Byte](math.max(buf.length * 2, kept + more))
        System.arraycopy(buf, pos, larger, 0, kept)
        buf = larger
      pos = 0
      end = kept

  // All of what the source lends: it is not lent again.
  private val keeping: ByteBuffer => Unit = lent =>
    val count = lent.remaining
    room(count)
    BufferBytes.get(lent, buf, end, count)
    end += count

  /** Reads more of the source behind what is kept: whether there was any. */
  private def fill()(using Async): Boolean =
    if pos == end then
      pos = 0
      end = 0
    source.readBuffer(keeping)

  /** Has `count` bytes kept, or fails: the source ended first. */
  private def need(count: Int)(using Async): Unit =
    while end - pos < count do
      if !fill() then
        throw new EOFException(s"The stream ended ${count - (end - pos)} bytes short of the $count that were to come")

  /** Keeps `bytes`, which were read of the source beyond what was wanted, to be given next. Only with nothing kept. */
  private def keep(bytes: Chunk[Byte]): Unit =
    pos = 0
    end = 0
    room(bytes.size)
    bytes.copyToArray(buf, 0)
    end = bytes.size

  private def out(count: Int): Chunk[Byte] =
    val bytes = ByteChunk.wrap(java.util.Arrays.copyOfRange(buf, pos, pos + count))
    pos += count
    bytes

  /** Whether the source is at its end, with nothing left to read. Waits until there is something, or the end. */
  def ended()(using Async): Boolean = end == pos && !fill()

  /** The next byte, as a number from 0 to 255, or -1 at the end. */
  def readByte()(using Async): Int =
    if end == pos && !fill() then -1
    else
      val byte = buf(pos) & 0xff
      pos += 1
      byte

  /** The next byte, as a number from 0 to 255. */
  def readU8()(using Async): Int =
    need(1)
    val value = buf(pos) & 0xff
    pos += 1
    value

  /** The next two bytes, as a number from 0 to 65535. */
  def readU16()(using Async): Int =
    need(2)
    val value = (buf(pos) & 0xff) << 8 | (buf(pos + 1) & 0xff)
    pos += 2
    value

  /** The next three bytes, as a number from 0: the length of an HTTP/2 frame. */
  def readU24()(using Async): Int =
    need(3)
    val value = (buf(pos) & 0xff) << 16 | (buf(pos + 1) & 0xff) << 8 | (buf(pos + 2) & 0xff)
    pos += 3
    value

  /** The next four bytes, as an `Int`. */
  def readInt()(using Async): Int =
    need(4)
    val value =
      (buf(pos) & 0xff) << 24 | (buf(pos + 1) & 0xff) << 16 | (buf(pos + 2) & 0xff) << 8 | (buf(pos + 3) & 0xff)
    pos += 4
    value

  /** The next eight bytes, as a `Long`. */
  def readLong()(using Async): Long =
    need(8)
    var value = 0L
    var i = 0
    while i < 8 do
      value = value << 8 | (buf(pos + i) & 0xff)
      i += 1
    pos += 8
    value

  /** What comes next, at most `max` bytes of it, or `null` at the end: what is here already, or else what the source
    * gives next. Waits only if nothing is here.
    */
  def readUpTo(max: Int)(using Async): Chunk[Byte] | Null =
    require(max > 0, s"A read is of something: $max")
    if end > pos then out(math.min(max, end - pos))
    else
      val next = source.readOrNull()
      if next == null || next.size <= max then next
      else
        val (wanted, beyond) = next.splitAt(max)
        keep(beyond)
        wanted

  def readOrNull()(using Async): Chunk[Byte] | Null = readUpTo(Int.MaxValue)

  override private[async] def readBuffer(f: ByteBuffer => Unit)(using Async): Boolean =
    if end > pos then
      val lent = ByteBuffer.wrap(buf, pos, end - pos)
      pos = end
      f(lent)
      true
    else source.readBuffer(f)

  /** The next `count` bytes, all of them. One read for a count that is small, a header's or a frame's: a body is better
    * read as it comes (`take`), which holds none of it here.
    */
  def readExactly(count: Int)(using Async): Chunk[Byte] =
    require(count >= 0, s"A count is not negative: $count")
    if count <= end - pos then out(count)
    else
      // What is here, and then what the source gives, as it gives it: none of it copied here but what goes beyond.
      var bytes: Chunk[Byte] = out(end - pos)
      while bytes.size < count do
        val next = readUpTo(count - bytes.size)
        if next == null then
          throw new EOFException(s"The stream ended ${count - bytes.size} bytes short of the $count that were to come")
        bytes = bytes ++ next
      bytes

  /** Passes over the next `count` bytes. */
  def skip(count: Long)(using Async): Unit = take(count).drain()

  // How far the bytes kept have been searched for a delimiter, from `pos`: they are not searched again.
  private var searched = 0

  /** The bytes before the next `delimiter`, which is passed over, or `null` at the end, with nothing before it. Fails
    * with a `ByteLimitException` once `max` bytes have come with no delimiter among them, and with an `EOFException` if
    * the source ends first.
    */
  def readUntil(delimiter: Byte, max: Int)(using Async): Chunk[Byte] | Null =
    require(max >= 0, s"A limit is not negative: $max")
    searched = 0
    var found = -1
    var atEnd = false
    while found < 0 && !atEnd do
      var i = pos + searched
      val limit = math.min(end, pos + max + 1) // the delimiter may be the byte after `max` others
      while i < limit && buf(i) != delimiter do i += 1
      if i < limit then found = i
      else if i - pos > max then
        throw new ByteLimitException(s"More than $max bytes came with no delimiter ($delimiter) among them")
      else
        searched = i - pos
        if !fill() then atEnd = true // which may have moved what is kept, and not what was searched of it
    if found >= 0 then
      val bytes = out(found - pos)
      pos += 1
      bytes
    else if end == pos then null
    else throw new EOFException(s"The stream ended ${end - pos} bytes into what was to end with a delimiter")

  /** The next line, without its ending, a line feed or a carriage return and a line feed, or `null` at the end. Its
    * bytes are text in `charset`, by default the one whose every byte is a character, as a header of HTTP's is read.
    * Fails as `readUntil` does, of a line longer than `max` bytes or one the source ends within.
    */
  def readLine(max: Int = 8192, charset: Charset = StandardCharsets.ISO_8859_1)(using Async): String | Null =
    val line = readUntil('\n'.toByte, max)
    if line == null then null
    else
      val bytes = line.toArray
      val length = if bytes.length > 0 && bytes(bytes.length - 1) == '\r' then bytes.length - 1 else bytes.length
      new String(bytes, 0, length, charset)

  /** The next `count` bytes as a source of their own, which ends after them: a body whose length is known, or one chunk
    * of a body sent in chunks. It reads them from here as it is read, holding none, so this reader is not read again
    * until that one has been read to its end, or `drain`ed. A read of it fails with an `EOFException` if the source
    * ends before the bytes have all come.
    */
  def take(count: Long): ByteReader.Bounded =
    require(count >= 0, s"A count is not negative: $count")
    new ByteReader.Bounded(this, count)

object ByteReader:

  /** So many bytes of a reader, as a source that ends after them (see `ByteReader.take`). */
  final class Bounded private[ByteReader] (reader: ByteReader, count: Long) extends ByteSource:
    private var left = count

    /** How many of its bytes have not been read. */
    def remaining: Long = left

    def readOrNull()(using Async): Chunk[Byte] | Null =
      if left == 0 then null
      else
        val next = reader.readUpTo(math.min(left, Int.MaxValue.toLong).toInt)
        if next == null then
          throw new EOFException(s"The stream ended $left bytes short of the $count that were to come")
        left -= next.size
        next

    /** Reads what is left of it, and keeps none: the reader it is of is then at what comes after. */
    def drain()(using Async): Unit = while readOrNull() != null do ()
