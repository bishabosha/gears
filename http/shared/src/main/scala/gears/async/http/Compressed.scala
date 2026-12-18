package gears.async.http

import gears.async.Async
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk

import java.io.IOException

/** How compressed bytes are laid out, around the platform's deflate (`Zlib`), which is all that is asked of a platform:
  * gzip (RFC 1952), deflate in zlib's wrapping (RFC 1950) or none (RFC 1951), and a web socket's messages (RFC 7692). A
  * piece in, and what it comes to out.
  */
private[http] object Compressed:
  private def fail(what: String): Nothing = throw new IOException(s"What was compressed cannot be read: $what")

  private def little(value: Long): Chunk[Byte] =
    ByteChunk.wrap(Array.tabulate[Byte](4)(i => (value >>> (8 * i)).toByte))

  // Gzip's head: deflate, no flags, no time, and a system that is not known.
  private def head: Chunk[Byte] = ByteChunk.wrap(Array[Byte](0x1f, 0x8b.toByte, 8, 0, 0, 0, 0, 0, 0, 0xff.toByte))

  /** Writes gzip, or deflate in zlib's wrapping, which is what HTTP calls `deflate`. Each piece is flushed, so that
    * what was written so far can be read from what was made so far.
    */
  final class Writer(gzip: Boolean):
    private val coder = Zlib.deflater(wrapped = !gzip)
    private val sum = if gzip then Zlib.sum() else null
    private var size = 0L
    private var ahead: Chunk[Byte] = if gzip then head else Chunk.empty

    private def led(made: Chunk[Byte]): Chunk[Byte] =
      val whole = ahead ++ made
      ahead = Chunk.empty
      whole

    def write(bytes: Chunk[Byte])(using Async): Chunk[Byte] =
      if bytes.isEmpty then Chunk.empty
      else
        val array = bytes.toArray
        if sum != null then sum.add(array)
        size += array.length
        led(coder(array))

    /** There is no more: what was still held back, and gzip's check and length. */
    def end()(using Async): Chunk[Byte] =
      val last = led(coder.end())
      if sum == null then last else last ++ little(sum.value) ++ little(size)

    /** Frees what it holds, whether or not it was ended. It may be called more than once. */
    def close(): Unit = coder.close()

  private inline val Detect = 0 // what it is, of the first two bytes
  private inline val Head = 1 // gzip's, a field at a time
  private inline val Body = 2 // deflate, of gzip
  private inline val Trailer = 3 // gzip's eight bytes
  private inline val Between = 4 // after one gzip, where another may begin, or nothing
  private inline val Plain = 5 // deflate with zlib's wrapping or none, to its end
  private inline val Done = 6

  /** Reads gzip, deflate in zlib's wrapping, or deflate with none, which some servers send for it: told by how the
    * bytes begin. Gzip that follows gzip is read as more of the same.
    */
  final class Reader:
    private var state = Detect
    private var held = Chunk.empty[Byte] // what has come of a part that has not all come
    private var coder: Zlib.Coder | Null = null
    private val sum = Zlib.sum()
    private var size = 0L
    private var flags = -1 // of gzip's head, those of its fields still to come: -1 before they are read

    private def inflater(wrapped: Boolean): Zlib.Coder =
      if coder != null then coder.nn.close()
      val made = Zlib.inflater(wrapped)
      coder = made
      made

    private def unsigned(index: Int): Int = held(index) & 0xff

    def read(bytes: Chunk[Byte])(using Async): Chunk[Byte] =
      held = held ++ bytes
      var out = Chunk.empty[Byte]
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
                held = Chunk.empty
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
              inflater(wrapped = false)
              sum.reset()
              size = 0
              state = Body
          case Body =>
            if held.isEmpty then more = false
            else
              val made = inflate()
              if made.nonEmpty then
                sum.add(made.toArray)
                size += made.size
                out = out ++ made
              if coder.nn.ended then state = Trailer
          case Trailer =>
            if held.size < 8 then more = false
            else
              def little(from: Int): Long =
                (0 until 4).foldLeft(0L)((value, i) => value | (unsigned(from + i).toLong << (8 * i)))
              if little(0) != sum.value then fail("its check does not match")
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
    private def inflate()(using Async): Chunk[Byte] =
      val in = coder.nn
      val made = in(held.toArray)
      held = if in.ended then held.drop(held.size - in.left) else Chunk.empty
      made

    /** There is no more: it fails if the bytes were cut short. */
    def end()(using Async): Unit =
      val whole = state match
        case Detect | Between => held.isEmpty // nothing at all is nothing compressed
        case Done             => true
        case Plain            =>
          // Deflate that ended with the last of the bytes: a platform may know of it only now.
          coder.nn.end()
          true
        case _ => false
      close()
      if !whole then fail("it was cut short")

    /** Frees what it holds, wherever it was read to. It may be called more than once. */
    def close(): Unit = if coder != null then coder.nn.close()

  /** Reads deflate with no wrapping, a piece at a time, over one window for as long as it is used: a web socket's
    * messages. A piece that ends the stream (a final block) ends the window too: what follows begins anew.
    */
  final class Windowed:
    private var coder: Zlib.Coder | Null = null

    def read(bytes: Array[Byte])(using Async): Chunk[Byte] =
      var out = Chunk.empty[Byte]
      var rest = bytes
      while rest.nonEmpty do
        var in = coder
        val fresh = in == null
        if in == null then
          in = Zlib.inflater(wrapped = false)
          coder = in
        out = out ++ in(rest)
        if !in.ended then rest = Array.emptyByteArray
        else
          // A final block: what is left of the piece, and what comes after, is a stream of its own.
          val left = in.left
          close()
          // One that had ended with the piece before may have known of it only now, having read none of this one.
          if left >= rest.length && fresh then fail("it ends where it begins")
          rest = java.util.Arrays.copyOfRange(rest, rest.length - left, rest.length)
      out

    def close(): Unit =
      val in = coder
      coder = null
      if in != null then in.close()
