package gears.streams.demos

import gears.async.streams.Binary
import gears.async.streams.Chunk
import gears.async.streams.Pipe
import gears.async.streams.Stream
import gears.async.streams.Text
import gears.io.demos.DemoIO.{InvalidFrame, StreamProtocol}

import java.io.EOFException
import java.nio.charset.StandardCharsets

/** The demos' framing (`DemoIO.StreamProtocol`: a four-byte length, then that many bytes of UTF-8) as stages of a
  * stream, for a connection's `reads` and `writes`. Decoding keeps what has arrived until it is a whole frame; encoding
  * is one chunk for each message.
  */
object StreamFrames {

  /** The messages in a stream of bytes, which arrives cut anywhere: a chunk may hold part of a frame, or many. Fails
    * with `InvalidFrame` at a length that is negative or above `max`, and with an `EOFException` if the bytes end
    * within a frame.
    */
  def decode(max: Int = StreamProtocol.MaxMessageLength): Pipe[Chunk[Byte], String] = chunks =>
    Stream.withEmitter[String] { emit =>
      var pending: Chunk[Byte] = Chunk.empty // arrived, and not yet a whole frame: joined and cut, never copied
      var size = -1 // the frame `pending` begins with, header and all, once its header has arrived
      for chunk <- chunks do
        pending ++= chunk
        var whole = true
        while whole do
          if size < 0 && pending.size >= StreamProtocol.HeaderLength then
            // Read once for a frame, however many chunks its body comes in.
            val length = Binary.decodeInt(pending)
            if length < 0 || length > max then throw new InvalidFrame(length)
            size = StreamProtocol.HeaderLength + length
          if size < 0 || pending.size < size then whole = false // the rest of it is still to come
          else
            val (frame, rest) = pending.splitAt(size)
            pending = rest
            size = -1
            emit(Text.decode(frame.drop(StreamProtocol.HeaderLength), StandardCharsets.UTF_8))
      if pending.nonEmpty then throw new EOFException(s"The stream ended with ${pending.size} bytes of a frame")
    }

  /** Each message as one chunk: its frame, the length and then the text. */
  val encode: Pipe[String, Chunk[Byte]] =
    for message <- _ yield
      val body = Text.encode(message, StandardCharsets.UTF_8)
      Binary.encodeInt(body.size) ++ body
}
