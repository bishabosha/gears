package gears.streams.demos

import gears.async.streams.Binary
import gears.async.streams.Chunk
import gears.async.streams.Pipe
import gears.async.streams.Stream
import gears.async.streams.Text
import gears.io.demos.DemoIO.{InvalidFrame, StreamProtocol}

import java.io.EOFException
import java.nio.charset.StandardCharsets

import language.experimental.captureChecking

/** The demos' framing (`DemoIO.StreamProtocol`: a four-byte length, then that many bytes of UTF-8) as stages of a
  * stream, for a connection's `reads` and `writes`. Decoding keeps what has arrived until it is a whole frame; encoding
  * is one chunk for each message.
  */
object StreamFrames {

  /** The messages in a stream of bytes, which arrives cut anywhere: a chunk may hold part of a frame, or many. Fails
    * with `InvalidFrame` at a length that is negative or above `max`, and with an `EOFException` if the bytes end
    * within a frame.
    */
  def decode(max: Int = StreamProtocol.MaxMessageLength): (chunks: Stream[Chunk[Byte]]^) -> Stream[String]^{chunks} =
    chunks => decodeBatches(max)(chunks).flatMap(batch => Stream(batch*))

  /** `decode`, with the messages that each chunk completed together, and nothing for a chunk that completed none: for a
    * peer that sends many at once, whose replies can then go back at once. Fails as `decode` does, after the messages
    * that came whole before the failure.
    */
  def decodeBatches(
      max: Int = StreamProtocol.MaxMessageLength
  ): (chunks: Stream[Chunk[Byte]]^) -> Stream[Vector[String]]^{chunks} = chunks =>
    Stream.withEmitter[Vector[String]] { emit =>
      var pending: Chunk[Byte] = Chunk.empty // arrived, and not yet a whole frame: joined and cut, never copied
      var size = -1 // the frame `pending` begins with, header and all, once its header has arrived
      for chunk <- chunks do
        pending ++= chunk
        var batch = Vector.empty[String]
        var invalid: InvalidFrame | Null = null
        var whole = true
        while whole do
          if size < 0 && pending.size >= StreamProtocol.HeaderLength then
            // Read once for a frame, however many chunks its body comes in.
            val length = Binary.decodeInt(pending)
            if length < 0 || length > max then invalid = new InvalidFrame(length)
            else size = StreamProtocol.HeaderLength + length
          if size < 0 || pending.size < size then whole = false // invalid, or the rest of it is still to come
          else
            val (frame, rest) = pending.splitAt(size)
            pending = rest
            size = -1
            batch :+= Text.decode(frame.drop(StreamProtocol.HeaderLength), StandardCharsets.UTF_8)
        if batch.nonEmpty then emit(batch)
        if invalid != null then throw invalid
      if pending.nonEmpty then throw new EOFException(s"The stream ended with ${pending.size} bytes of a frame")
    }

  /** A message's frame: the length and then the text. */
  private def frame(message: String): Chunk[Byte] =
    val body = Text.encode(message, StandardCharsets.UTF_8)
    Binary.encodeInt(body.size) ++ body

  /** Each message as one chunk: its frame. */
  val encode: (messages: Stream[String]^) -> Stream[Chunk[Byte]]^{messages} =
    messages => for message <- messages yield frame(message)

  /** Each batch of messages as one chunk, their frames one after another: what goes out in one write. */
  val encodeBatch: (batches: Stream[Vector[String]]^) -> Stream[Chunk[Byte]]^{batches} =
    batches => for batch <- batches yield batch.foldLeft(Chunk.empty[Byte])(_ ++ frame(_))
}
