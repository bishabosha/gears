package gears.async.http

import gears.async.Async
import gears.async.streams.Bytes

import java.io.IOException
import java.nio.ByteBuffer
import java.util.zip.CRC32
import java.util.zip.DataFormatException
import java.util.zip.Deflater
import java.util.zip.Inflater

/** The platform's deflate, here the JDK's over zlib, and its CRC-32: all of compression that is a platform's. How what
  * is compressed is laid out around them is in `Compressed`.
  */
private[http] object Zlib:

  /** Bytes in, and the bytes they come to out, a piece at a time. */
  trait Coder:
    /** What `bytes` come to, with all that came before: everything that can be told of them so far. One that reads
      * reads no further than the end of what was compressed. They are between the position and the limit of a buffer
      * over an array, which is read, and not kept.
      */
    def apply(bytes: ByteBuffer)(using Async): Bytes

    /** There is no more. Of one that writes, this is what was still held back; one that reads fails, with an
      * `IOException`, if it has not read the end of what was compressed.
      */
    def end()(using Async): Bytes

    /** Of one that reads: whether it has read the end of what was compressed. */
    def ended: Boolean = false

    /** Of one that has read the end: how many of the bytes it was last given came after it. */
    def left: Int = 0

    /** Of one that keeps it (`summed`): the CRC-32, gzip's check, of the bytes that are not compressed, that it was
      * given if it writes and that it made if it reads.
      */
    def sum: Long = 0L

    /** Frees what it holds, whether or not it was ended. It may be called more than once. */
    def close(): Unit

  /** What a coder makes, a piece at a time, in room that is kept from one piece to the next until it is given away. */
  private final class Made:
    private var out = Bytes.empty
    var room: Array[Byte] = Array.emptyByteArray

    /** Begins a piece, which is likely to come to so much. */
    def begin(likely: Int): Unit =
      out = Bytes.empty
      val size = math.min(32 * 1024, math.max(256, likely))
      if room.length < size then room = new Array[Byte](size)

    /** `count` bytes were put in `room`. */
    def took(count: Int): Unit = if count > 0 then
      if count >= room.length / 2 then
        out = out ++ Bytes.wrap(room).take(count)
        room = new Array[Byte](room.length)
      else out = out ++ Bytes.wrap(java.util.Arrays.copyOf(room, count))

    /** What was made of the piece. */
    def result(): Bytes =
      val whole = out
      out = Bytes.empty
      whole

  /** Writes deflate, in zlib's wrapping if `wrapped` and in none if not, each piece flushed (`Z_SYNC_FLUSH`), over one
    * window for as long as it is used. The window is of `bits` bits: 15, or where the platform can be asked for another
    * (`windows`), 9 to 15.
    */
  def deflater(bits: Int = 15, wrapped: Boolean = false, summed: Boolean = false): Coder =
    if bits != 15 then RawDeflate(bits)
    else
      new Coder:
        private val deflater = new Deflater(Deflater.DEFAULT_COMPRESSION, !wrapped)
        private val crc = if summed then new CRC32 else null
        private val made = new Made
        private var closed = false

        override def sum: Long = if crc == null then 0L else crc.getValue

        def apply(bytes: ByteBuffer)(using Async): Bytes =
          val from = bytes.arrayOffset() + bytes.position()
          made.begin(bytes.remaining() / 2)
          if crc != null then crc.update(bytes.array(), from, bytes.remaining())
          deflater.setInput(bytes.array(), from, bytes.remaining())
          var more = true
          while more do
            val room = made.room
            val count = deflater.deflate(room, 0, room.length, Deflater.SYNC_FLUSH)
            made.took(count)
            more = count == room.length // filled: there may be more to come out
          made.result()

        def end()(using Async): Bytes =
          made.begin(256)
          deflater.finish()
          while !deflater.finished() do
            val room = made.room
            made.took(deflater.deflate(room, 0, room.length, Deflater.NO_FLUSH))
          made.result()

        def close(): Unit = if !closed then
          closed = true
          deflater.end()

  /** Whether deflate can be written over a window smaller than the largest. */
  def windows: Boolean = RawDeflate.windows

  /** Reads deflate, in zlib's wrapping if `wrapped` and in none if not, to its end: `summed`, keeping the sum. */
  def inflater(wrapped: Boolean = false, summed: Boolean = false): Coder = new Coder:
    private val inflater = new Inflater(!wrapped)
    private val crc = if summed then new CRC32 else null

    override def sum: Long = if crc == null then 0L else crc.getValue
    private var closed = false
    private var rest = 0
    private val made = new Made

    def apply(bytes: ByteBuffer)(using Async): Bytes =
      made.begin(bytes.remaining() * 4)
      inflater.setInput(bytes.array(), bytes.arrayOffset() + bytes.position(), bytes.remaining())
      try
        var more = true
        while more do
          val count = inflater.inflate(made.room)
          if crc != null then crc.update(made.room, 0, count)
          made.took(count)
          if inflater.needsDictionary() then
            throw new IOException("What was compressed cannot be read: it needs a dictionary")
          more = !inflater.finished() && (count > 0 || !inflater.needsInput())
      catch
        case e: DataFormatException =>
          throw new IOException(s"What was compressed cannot be read: ${e.getMessage}")
      if inflater.finished() then rest = inflater.getRemaining
      made.result()

    def end()(using Async): Bytes =
      if !inflater.finished() then throw new IOException("What was compressed cannot be read: it was cut short")
      Bytes.empty

    override def ended: Boolean = inflater.finished()

    override def left: Int = rest

    def close(): Unit = if !closed then
      closed = true
      inflater.end()
