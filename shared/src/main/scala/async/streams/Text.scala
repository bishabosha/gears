package gears.async.streams

import java.nio.charset.Charset

/** Text as chunks of bytes. */
object Text:

  /** `text` encoded in `charset`: what `decode` reads. */
  def encode(text: String, charset: Charset): Chunk[Byte] = ByteChunk.wrap(text.getBytes(charset))

  /** `bytes` decoded as text in `charset`. They are taken to be whole: a character cut at either end is malformed. */
  def decode(bytes: Chunk[Byte], charset: Charset): String = bytes match
    case leaf: Chunk.Bytes => leaf.decode(charset) // one array: decoded where it is
    case _                 => new String(bytes.toArray, charset)
