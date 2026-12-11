package gears.async.streams

import java.nio.ByteBuffer
import java.nio.CharBuffer
import java.nio.charset.Charset
import java.nio.charset.CodingErrorAction

import language.experimental.captureChecking

/** Text as chunks of bytes. */
object Text:

  /** `text` encoded in `charset`: what `decode` reads. */
  def encode(text: String, charset: Charset): Chunk[Byte] = ByteChunk.wrap(text.getBytes(charset))

  /** `bytes` decoded as text in `charset`. They are taken to be whole: a character cut at either end is malformed. */
  def decode(bytes: Chunk[Byte], charset: Charset): String = bytes match
    case leaf: Chunk.Bytes => leaf.decode(charset) // one array: decoded where it is
    case _                 => new String(bytes.toArray, charset)

  /** The text of a stream of bytes in `charset`, which arrives cut anywhere: a character cut across chunks is kept
    * until the rest of it comes, and emitted with the text that follows. Nothing is emitted for a chunk that completed
    * no character. Bytes that are no character, and a character the stream ends within, are each the replacement
    * character.
    */
  def decoding(charset: Charset): (chunks: Stream[Chunk[Byte]]^) -> Stream[String]^{chunks} = chunks =>
    Stream.withEmitter[String] { emit =>
      val decoder = charset
        .newDecoder()
        .onMalformedInput(CodingErrorAction.REPLACE)
        .onUnmappableCharacter(CodingErrorAction.REPLACE)
      var rest = new Array[Byte](0) // the start of a character, arrived without its end
      def decode(bytes: Array[Byte], last: Boolean): String =
        val in = ByteBuffer.wrap(bytes)
        val out = CharBuffer.allocate(math.ceil(bytes.length * decoder.maxCharsPerByte().toDouble).toInt + 8)
        decoder.decode(in, out, last)
        if last then decoder.flush(out)
        rest = new Array[Byte](in.remaining())
        in.get(rest)
        out.flip()
        out.toString
      for chunk <- chunks do
        val text = decode(if rest.isEmpty then chunk.toArray else rest ++ chunk.toArray, last = false)
        if text.nonEmpty then emit(text)
      val text = decode(rest, last = true)
      if text.nonEmpty then emit(text)
    }

  /** The lines of a stream of text, which arrives cut anywhere: each without its ending, a line feed or a carriage
    * return and a line feed. What follows the last ending is a line too, unless it is empty.
    */
  val lines: (texts: Stream[String]^) -> Stream[String]^{texts} = texts =>
    Stream.withEmitter[String] { emit =>
      var pending = "" // arrived, and not yet ended
      for text <- texts do
        pending += text
        var end = pending.indexOf('\n')
        while end >= 0 do
          val line = pending.substring(0, end)
          pending = pending.substring(end + 1)
          emit(if line.endsWith("\r") then line.dropRight(1) else line)
          end = pending.indexOf('\n')
      if pending.nonEmpty then emit(pending)
    }
