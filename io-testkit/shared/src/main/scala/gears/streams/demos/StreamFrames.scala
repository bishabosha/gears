package gears.streams.demos

import gears.async.Async
import gears.async.streams.Binary
import gears.async.streams.Chunk
import gears.async.streams.Pipe
import gears.async.streams.Stream
import gears.async.streams.Text
import gears.io.demos.DemoIO.{InvalidFrame, StreamProtocol}

import java.io.EOFException
import java.nio.charset.StandardCharsets

/** The demos' framing (`DemoIO.StreamProtocol`: a four-byte length, then that many bytes of UTF-8) as stages of a
  * stream, for a connection's `reads` and `writes`. Decoding is a loop: read what the next frame needs, emit it. Encoding is one chunk for each
  * message.
  */
object StreamFrames {

  /** The messages in a stream of bytes, which arrives cut anywhere: a chunk may hold part of a frame, or many. Fails
    * with `InvalidFrame` at a length that is negative or above `max`, and with an `EOFException` if the bytes end
    * within a frame.
    */
  def decode(max: Int = StreamProtocol.MaxMessageLength): Pipe[Chunk[Byte], String] =
    _.transform { (chunks, out) =>
      val bytes = new ByteReader(chunks)
      var header = bytes.readExactly(StreamProtocol.HeaderLength)
      while header.nonEmpty do
        val length = Binary.decodeInt(header)
        if length < 0 || length > max then throw new InvalidFrame(length)
        val body = bytes.readExactly(length)
        if body.size < length then throw new EOFException("The stream ended between a frame's header and its body")
        out.emit(Text.decode(body, StandardCharsets.UTF_8))
        header = bytes.readExactly(StreamProtocol.HeaderLength)
    }

  /** Each message as one chunk: its frame, the length and then the text. */
  val encode: Pipe[String, Chunk[Byte]] =
    _.map { message =>
      val body = Text.encode(message, StandardCharsets.UTF_8)
      Binary.encodeInt(body.size) ++ body
    }

  /** A stream of chunks read as bytes, however they were cut. What a chunk held beyond what was asked for is kept, as
    * chunks: joined and cut, never copied.
    */
  private final class ByteReader(chunks: Stream.Reader[Chunk[Byte]]) {
    private var pending: Chunk[Byte] = Chunk.empty // read from the stream, not yet asked for

    /** The next `n` bytes; none, an empty chunk, if the stream has ended and none are left (or `n` is zero). Fails
      * with an `EOFException` if it ended with some, but fewer.
      */
    def readExactly(n: Int)(using Async): Chunk[Byte] = {
      var ended = false
      while pending.size < n && !ended do
        val chunk = chunks.readOrNull()
        if chunk != null then pending ++= chunk
        else ended = true
      if pending.size < n && pending.nonEmpty then
        throw new EOFException(s"The stream ended with ${pending.size} of $n bytes")
      val (taken, rest) = pending.splitAt(n)
      pending = rest
      taken
    }
  }
}
