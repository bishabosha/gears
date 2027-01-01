package gears.async.http

import gears.async.Async
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.Scope.{Opening, Resource}

import java.io.IOException
import java.nio.ByteBuffer

import language.experimental.captureChecking

/** How compressed bytes are laid out, around the platform's deflate (`Zlib`), which is all that is asked of a platform:
  * gzip (RFC 1952), deflate in zlib's wrapping (RFC 1950) or none (RFC 1951), and a web socket's messages (RFC 7692). A
  * piece in, and what it comes to out.
  */
private[http] object Compressed:
  private def fail(what: String): Nothing = throw new IOException(s"What was compressed cannot be read: $what")

  private def little(value: Long): Bytes =
    Bytes.wrap(Array.tabulate[Byte](4)(i => (value >>> (8 * i)).toByte))

  // Gzip's head: deflate, no flags, no time, and a system that is not known.
  private def head: Bytes = Bytes.wrap(Array[Byte](0x1f, 0x8b.toByte, 8, 0, 0, 0, 0, 0, 0, 0xff.toByte))

  /** Writes gzip, or deflate in zlib's wrapping, which is what HTTP calls `deflate`. Each piece is flushed, so that
    * what was written so far can be read from what was made so far.
    */
  def writer(gzip: Boolean)(using s: Scope^, a: Async^): Writer^{s} = Scope.open(new Writer(gzip))

  final class Writer private[Compressed] (gzip: Boolean)(using Opening^) extends Resource:
    private val coder = Zlib.deflater(wrapped = !gzip, summed = gzip)
    private var size = 0L
    private var ahead: Bytes = if gzip then head else Bytes.empty

    private def led(made: Bytes): Bytes =
      val whole = ahead ++ made
      ahead = Bytes.empty
      whole

    def write(bytes: Bytes)(using Async^): Bytes =
      if bytes.isEmpty then Bytes.empty
      else
        size += bytes.size
        led(bytes.lend(coder(_)))

    /** There is no more: what was still held back, and gzip's check and length. */
    def end()(using Async^): Bytes =
      val last = led(coder.end())
      if gzip then last ++ little(coder.sum) ++ little(size) else last

    /** Frees what it holds, whether or not it was ended. */
    def release()(using Ending^, Async^): Unit = coder.close()

  private inline val Detect = 0 // what it is, of the first two bytes
  private inline val Head = 1 // gzip's, a field at a time
  private inline val Body = 2 // deflate, of gzip
  private inline val Trailer = 3 // gzip's eight bytes
  private inline val Between = 4 // after one gzip, where another may begin, or nothing
  private inline val Plain = 5 // deflate with zlib's wrapping or none, to its end
  private inline val Done = 6

  /** Reads gzip, deflate in zlib's wrapping, or deflate with none, which some servers send for it: told by how the
    * bytes begin. Gzip that follows gzip is read as more of the same.
    *
    * It holds memory of the platform's until the bytes have ended, or the scope has.
    */
  def reader()(using s: Scope^, a: Async^): Reader^{s} = Scope.open(new Reader)

  final class Reader private[Compressed] ()(using Opening^) extends Resource:
    private var state = Detect
    private var held = Bytes.empty // what has come of a part that has not all come
    private var coder: Zlib.Coder | Null = null
    private var size = 0L
    private var flags = -1 // of gzip's head, those of its fields still to come: -1 before they are read

    private def inflater(wrapped: Boolean, summed: Boolean = false): Zlib.Coder =
      if coder != null then coder.nn.close()
      val made = Zlib.inflater(wrapped, summed)
      coder = made
      made

    private def unsigned(index: Int): Int = held(index) & 0xff

    def read(bytes: Bytes)(using Async^): Bytes =
      held = held ++ bytes
      var out = Bytes.empty
      var more = true
      // What is held is of the part that `state` says, from its beginning: `more`, while there may be a whole part.
      while more do
        state match
          case Detect | Between =>
            if held.size < 2 then more = false
            else if unsigned(0) == 0x1f && unsigned(1) == 0x8b then
              state = Head
              flags = -1
            else if state == Between then fail("something follows its end")
            else
              val zlib = (unsigned(0) & 0x0f) == 8 && ((unsigned(0) << 8) | unsigned(1)) % 31 == 0
              inflater(wrapped = zlib)
              state = Plain
          case Head =>
            if flags < 0 then
              // The fixed part: the method and the flags, and the time, the extra flags and the system, passed over.
              if held.size < 10 then more = false
              else
                if unsigned(2) != 8 then fail("gzip of a method that is not deflate")
                flags = unsigned(3) & (2 | 4 | 8 | 16)
                held = held.drop(10)
            else if (flags & 4) != 0 then
              // An extra field: its length, of two bytes, and then that many.
              if held.size < 2 || held.size < 2 + (unsigned(0) | (unsigned(1) << 8)) then more = false
              else
                held = held.drop(2 + (unsigned(0) | (unsigned(1) << 8)))
                flags &= ~4
            else if (flags & (8 | 16)) != 0 then
              // A name, and then a comment, each to its zero: what comes before that is passed over as it comes.
              val zero = held.indexOf(0.toByte)
              if zero < 0 then
                held = Bytes.empty
                more = false
              else
                held = held.drop(zero + 1)
                flags &= ~(if (flags & 8) != 0 then 8 else 16)
            else if (flags & 2) != 0 then
              // A check of the head, of two bytes.
              if held.size < 2 then more = false
              else
                held = held.drop(2)
                flags = 0
            else
              inflater(wrapped = false, summed = true)
              size = 0
              state = Body
          case Body =>
            if held.isEmpty then more = false
            else
              val made = inflate()
              size += made.size
              out = out ++ made
              if coder.nn.ended then state = Trailer
          case Trailer =>
            if held.size < 8 then more = false
            else
              def little(from: Int): Long =
                (0 until 4).foldLeft(0L)((value, i) => value | (unsigned(from + i).toLong << (8 * i)))
              if little(0) != coder.nn.sum then fail("its check does not match")
              if little(4) != (size & 0xffffffffL) then fail("its length does not match")
              held = held.drop(8)
              state = Between
          case Plain =>
            if held.isEmpty then more = false
            else
              out = out ++ inflate()
              if coder.nn.ended then state = Done
          case _ =>
            if held.nonEmpty then fail("something follows its end")
            more = false
      out

    // What is held, read as deflate: what of it follows deflate's end, where that was in it, is held still.
    private def inflate()(using Async^): Bytes =
      val in = coder.nn
      val made = held.lend(in(_))
      held = if in.ended then held.drop(held.size - in.left) else Bytes.empty
      made

    /** There is no more: it fails if the bytes were cut short. */
    def end()(using Async^): Unit =
      val whole = state match
        case Detect | Between => held.isEmpty // nothing at all is nothing compressed
        case Done             => true
        case Plain            =>
          // Deflate that ended with the last of the bytes: a platform may know of it only now.
          coder.nn.end()
          true
        case _ => false
      free()
      if !whole then fail("it was cut short")

    // A coder may be closed more than once.
    private def free(): Unit = if coder != null then coder.nn.close()

    /** Frees what it holds, wherever it was read to. */
    def release()(using Ending^, Async^): Unit = free()

  /** Reads deflate with no wrapping, a piece at a time, over one window for as long as it is used: a web socket's
    * messages. A piece that ends the stream (a final block) ends the window too: what follows begins anew.
    *
    * It holds memory of the platform's from when it is first read with, until it is `reset` or the scope has ended.
    */
  def windowed()(using s: Scope^, a: Async^): Windowed^{s} = Scope.open(new Windowed)

  final class Windowed private[Compressed] ()(using Opening^) extends Resource:
    private var coder: Zlib.Coder | Null = null

    /** What `bytes` come to: those between the position and the limit of a buffer over an array, which is left at its
      * limit.
      */
    def read(bytes: ByteBuffer^)(using Async^): Bytes =
      var out = Bytes.empty
      while bytes.hasRemaining do
        val count = bytes.remaining
        var in = coder
        val fresh = in == null
        if in == null then
          in = Zlib.inflater(wrapped = false)
          coder = in
        out = out ++ in(bytes.duplicate())
        if !in.ended then bytes.position(bytes.limit())
        else
          // A final block: what is left of the piece, and what comes after, is a stream of its own.
          val left = in.left
          reset()
          // One that had ended with the piece before may have known of it only now, having read none of this one.
          if left >= count && fresh then fail("it ends where it begins")
          bytes.position(bytes.limit() - left)
      out

    /** Frees the window: what is read next begins anew. */
    def reset(): Unit =
      val in = coder
      coder = null
      if in != null then in.close()

    def release()(using Ending^, Async^): Unit = reset()
