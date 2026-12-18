package gears.async.http

import gears.async.Async

import java.io.ByteArrayOutputStream
import java.io.IOException
import java.util.zip.CRC32
import java.util.zip.DataFormatException
import java.util.zip.Deflater
import java.util.zip.Inflater

/** The platform's compression, here the JDK's over zlib: see `ContentEncoding`, which is what uses it. */
private[http] object Zlib:

  /** Bytes in, and the bytes they come to out, a piece at a time. */
  trait Coder:
    /** What `bytes` come to, with all that came before: everything that can be told of them so far. */
    def apply(bytes: Array[Byte])(using Async): Array[Byte]

    /** There is no more: what was still held back. For one that reads, it fails if the bytes were cut short. */
    def end()(using Async): Array[Byte]

    /** Frees what it holds, whether or not it was ended. It may be called more than once. */
    def close(): Unit

  /** Writes gzip, or deflate in zlib's wrapping, which is what HTTP calls `deflate`. */
  def compressor(gzip: Boolean): Coder = new Coder:
    private val deflater = new Deflater(Deflater.DEFAULT_COMPRESSION, gzip) // gzip's wrapping is written here
    private val crc = new CRC32
    private var size = 0L
    private var started = false
    private var closed = false
    private val buffer = new Array[Byte](8192)

    private def drain(out: ByteArrayOutputStream, flush: Int): Unit =
      var more = true
      while more do
        val count = deflater.deflate(buffer, 0, buffer.length, flush)
        out.write(buffer, 0, count)
        more = count == buffer.length // filled: there may be more to come out

    private def header(out: ByteArrayOutputStream): Unit =
      if gzip && !started then out.write(Array[Byte](0x1f, 0x8b.toByte, 8, 0, 0, 0, 0, 0, 0, 0xff.toByte))
      started = true

    def apply(bytes: Array[Byte])(using Async): Array[Byte] =
      val out = new ByteArrayOutputStream
      header(out)
      if bytes.nonEmpty then
        crc.update(bytes)
        size += bytes.length
        deflater.setInput(bytes)
        drain(out, Deflater.SYNC_FLUSH) // so that what was written can be read, and not held for more
      out.toByteArray

    def end()(using Async): Array[Byte] =
      val out = new ByteArrayOutputStream
      header(out)
      deflater.finish()
      while !deflater.finished() do
        val count = deflater.deflate(buffer, 0, buffer.length, Deflater.NO_FLUSH)
        out.write(buffer, 0, count)
      if gzip then
        little(out, crc.getValue)
        little(out, size)
      close()
      out.toByteArray

    def close(): Unit = if !closed then
      closed = true
      deflater.end()

  /** Writes deflate with no wrapping, each piece flushed (`Z_SYNC_FLUSH`), over one window for as long as it is used: a
    * web socket's messages (RFC 7692). It is never ended, only closed. The window is of `bits` bits: 15, or where the
    * platform can be asked for another (`windows`), 9 to 15.
    */
  def rawCompressor(bits: Int = 15): Coder = if bits != 15 then RawDeflate(bits) else whole()

  /** Whether deflate can be written over a window smaller than the largest. */
  def windows: Boolean = RawDeflate.windows

  private def whole(): Coder = new Coder:
    private val deflater = new Deflater(Deflater.DEFAULT_COMPRESSION, true)
    private var closed = false
    private val buffer = new Array[Byte](8192)

    def apply(bytes: Array[Byte])(using Async): Array[Byte] =
      val out = new ByteArrayOutputStream
      deflater.setInput(bytes)
      var more = true
      while more do
        val count = deflater.deflate(buffer, 0, buffer.length, Deflater.SYNC_FLUSH)
        out.write(buffer, 0, count)
        more = count == buffer.length
      out.toByteArray

    def end()(using Async): Array[Byte] = Array.emptyByteArray

    def close(): Unit = if !closed then
      closed = true
      deflater.end()

  /** Reads deflate with no wrapping, a piece at a time, over one window for as long as it is used. A piece that ends
    * the stream (a final block) ends the window too: what follows begins anew.
    */
  def rawDecompressor(): Coder = new Coder:
    private val inflater = new Inflater(true)
    private var closed = false
    private val buffer = new Array[Byte](8192)

    def apply(bytes: Array[Byte])(using Async): Array[Byte] =
      val out = new ByteArrayOutputStream
      inflater.setInput(bytes)
      try
        var more = true
        while more do
          val count = inflater.inflate(buffer)
          out.write(buffer, 0, count)
          if inflater.needsDictionary() then throw new IOException("What was compressed cannot be read: a dictionary")
          if inflater.finished() then
            // A final block: what is left of the piece, and what comes after, is a stream of its own.
            val left = inflater.getRemaining
            inflater.reset()
            inflater.setInput(bytes, bytes.length - left, left)
            more = left > 0
          else more = count > 0 || !inflater.needsInput()
      catch
        case e: DataFormatException =>
          throw new IOException(s"What was compressed cannot be read: ${e.getMessage}")
      out.toByteArray

    def end()(using Async): Array[Byte] = Array.emptyByteArray

    def close(): Unit = if !closed then
      closed = true
      inflater.end()

  private def little(out: ByteArrayOutputStream, value: Long): Unit =
    var i = 0
    while i < 4 do
      out.write(((value >>> (8 * i)) & 0xff).toInt)
      i += 1

  /** Reads gzip, deflate in zlib's wrapping, or deflate with none, which some servers send for it: told by how the
    * bytes begin. Gzip that follows gzip is read as more of the same.
    */
  def decompressor(): Coder = new Coder:
    private inline val Detect = 0 // what it is, of the first two bytes
    private inline val Header = 1 // gzip's, a field at a time
    private inline val Body = 2 // deflate, of gzip
    private inline val Trailer = 3 // gzip's eight bytes
    private inline val Between = 4 // after one gzip, where another may begin, or nothing
    private inline val Plain = 5 // deflate with zlib's wrapping or none, to its end
    private inline val Done = 6

    private var state = Detect
    private var inflater: Inflater | Null = null
    private val crc = new CRC32
    private var size = 0L
    private val held = new ByteArrayOutputStream // bytes of a part that has not all arrived
    private var field = 0 // which byte of the header's fixed part, from 2: 10 once it is read
    private var flags = 0
    private var extra = -1 // how much of the extra field is left, once its length is read
    private var closed = false
    private val buffer = new Array[Byte](8192)

    private def fail(what: String): Nothing = throw new IOException(s"What was compressed cannot be read: $what")

    private def inflate(bytes: Array[Byte], from: Int, out: ByteArrayOutputStream, checked: Boolean): Int =
      val in = inflater.nn
      in.setInput(bytes, from, bytes.length - from)
      try
        var more = true
        while more do
          val count = in.inflate(buffer)
          if count > 0 then
            out.write(buffer, 0, count)
            if checked then
              crc.update(buffer, 0, count)
              size += count
          if in.needsDictionary() then fail("it needs a dictionary")
          more = !in.finished() && (count > 0 || !in.needsInput())
      catch case e: DataFormatException => fail(String.valueOf(e.getMessage))
      bytes.length - in.getRemaining // where what it did not take begins

    private def fresh(nowrap: Boolean): Unit =
      if inflater != null then inflater.nn.end()
      inflater = new Inflater(nowrap)

    def apply(bytes: Array[Byte])(using Async): Array[Byte] =
      val out = new ByteArrayOutputStream
      var at = 0
      while at < bytes.length do
        state match
          case Detect | Between =>
            held.write(bytes(at))
            at += 1
            if held.size == 2 then
              val first = held.toByteArray
              held.reset()
              if (first(0) & 0xff) == 0x1f && (first(1) & 0xff) == 0x8b then
                state = Header
                field = 2
                crc.reset()
                size = 0
              else if state == Between then fail("something follows its end")
              else
                val zlib = (first(0) & 0x0f) == 8 && (((first(0) & 0xff) << 8) | (first(1) & 0xff)) % 31 == 0
                fresh(nowrap = !zlib)
                state = Plain
                inflate(first, 0, out, checked = false): Unit
                if inflater.nn.finished() then state = Done
          case Header =>
            def next(): Int =
              val b = bytes(at) & 0xff
              at += 1
              b
            if field < 10 then
              // The fixed part: the method, the flags, and the time, the extra flags and the system, passed over.
              val b = next()
              if field == 2 && b != 8 then fail("gzip of a method that is not deflate")
              if field == 3 then flags = b
              field += 1
            else if (flags & 4) != 0 then
              // An extra field: its length, of two bytes, and then that many.
              val b = next()
              if extra < 0 then
                held.write(b)
                if held.size == 2 then
                  val length = held.toByteArray
                  held.reset()
                  extra = (length(0) & 0xff) | ((length(1) & 0xff) << 8)
              else extra -= 1
              if extra == 0 then
                extra = -1
                flags &= ~4
            else if (flags & 8) != 0 then { if next() == 0 then flags &= ~8 } // a name, to its zero
            else if (flags & 16) != 0 then { if next() == 0 then flags &= ~16 } // a comment, to its zero
            else if (flags & 2) != 0 then
              held.write(next()) // a check of the header, of two bytes
              if held.size == 2 then
                held.reset()
                flags &= ~2
            if field == 10 && (flags & (2 | 4 | 8 | 16)) == 0 then
              fresh(nowrap = true)
              state = Body
          case Body =>
            at = inflate(bytes, at, out, checked = true)
            if inflater.nn.finished() then state = Trailer
          case Trailer =>
            held.write(bytes(at))
            at += 1
            if held.size == 8 then
              val trailer = held.toByteArray
              held.reset()
              def little(from: Int): Long =
                (0 until 4).foldLeft(0L)((sum, i) => sum | ((trailer(from + i) & 0xffL) << (8 * i)))
              if little(0) != crc.getValue then fail("its check does not match")
              if little(4) != (size & 0xffffffffL) then fail("its length does not match")
              state = Between
          case Plain =>
            at = inflate(bytes, at, out, checked = false)
            if inflater.nn.finished() then
              if at < bytes.length then fail("something follows its end")
              state = Done
          case Done => fail("something follows its end")
      out.toByteArray

    def end()(using Async): Array[Byte] =
      val whole = state match
        case Detect  => held.size == 0 // nothing at all is nothing compressed
        case Between => held.size == 0
        case Done    => true
        case Plain   => inflater.nn.finished()
        case _       => false
      close()
      if !whole then fail("it was cut short")
      Array.emptyByteArray

    def close(): Unit = if !closed then
      closed = true
      if inflater != null then inflater.nn.end()
