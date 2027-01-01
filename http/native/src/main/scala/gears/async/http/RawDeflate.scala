package gears.async.http

import gears.async.Async
import gears.async.streams.Bytes

import java.io.ByteArrayOutputStream
import java.io.IOException
import java.nio.ByteBuffer
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

/** Deflate with no wrapping over a window smaller than the largest: zlib's own, asked for directly, as
  * `java.util.zip.Deflater` has no way to say so. The stream and its output buffer are a zone's, freed on `close`.
  */
private[http] object RawDeflate:
  val windows = true

  /** zlib's `z_stream`, as it is laid out where `long` is of 64 bits: which is every system this is built for. */
  private type ZStream = CStruct14[
    Ptr[Byte], // next_in
    CUnsignedInt, // avail_in
    CUnsignedLong, // total_in
    Ptr[Byte], // next_out
    CUnsignedInt, // avail_out
    CUnsignedLong, // total_out
    CString, // msg
    Ptr[Byte], // state
    Ptr[Byte], // zalloc
    Ptr[Byte], // zfree
    Ptr[Byte], // opaque
    CInt, // data_type
    CUnsignedLong, // adler
    CUnsignedLong // reserved
  ]

  @extern @link("z")
  private object z:
    def zlibVersion(): CString = extern
    // What `deflateInit2` is a macro for: zlib checks that the caller's stream is the one it was built with.
    def deflateInit2_(
        stream: Ptr[ZStream],
        level: CInt,
        method: CInt,
        windowBits: CInt,
        memLevel: CInt,
        strategy: CInt,
        version: CString,
        streamSize: CInt
    ): CInt = extern
    def deflate(stream: Ptr[ZStream], flush: CInt): CInt = extern
    def deflateEnd(stream: Ptr[ZStream]): CInt = extern

  private inline val Ok = 0
  private inline val BufError = -5
  private inline val SyncFlush = 2
  private inline val Deflated = 8
  private inline val Room = 8192

  def apply(bits: Int): Zlib.Coder = new Zlib.Coder:
    private val zone = Zone.open()
    private val stream = zone.alloc(sizeof[ZStream]).asInstanceOf[Ptr[ZStream]]
    private val out = zone.alloc(Room.toUSize)
    private var open = false
    locally:
      var i = 0
      while i < sizeof[ZStream].toInt do
        stream.asInstanceOf[Ptr[Byte]](i) = 0.toByte
        i += 1
      // No wrapping is asked for by a window that is negative. Level and strategy are zlib's defaults.
      val made = z.deflateInit2_(stream, -1, Deflated, -bits, 8, 0, z.zlibVersion(), sizeof[ZStream].toInt)
      if made != Ok then
        zone.close()
        throw new IOException(s"zlib would not write deflate over a window of $bits bits: $made")
      open = true

    def apply(bytes: ByteBuffer)(using Async): Bytes =
      if !open then throw new IOException("The compressor has been closed")
      val result = new ByteArrayOutputStream
      // Read from where the array is: nothing waits, and nothing moves it, between here and the end of the call.
      stream._1 = if !bytes.hasRemaining() then out else bytes.array().at(bytes.arrayOffset() + bytes.position())
      stream._2 = bytes.remaining().toUInt
      var more = true
      while more do
        stream._4 = out
        stream._5 = Room.toUInt
        val code = z.deflate(stream, SyncFlush)
        // A flush with nothing new to flush is no failure.
        if code != Ok && code != BufError then throw new IOException(s"zlib failed to compress: $code")
        val made = Room - stream._5.toInt
        var i = 0
        while i < made do
          result.write(out(i))
          i += 1
        more = made == Room
      Bytes.wrap(result.toByteArray)

    def end()(using Async): Bytes = Bytes.empty

    def close(): Unit = if open then
      open = false
      z.deflateEnd(stream): Unit
      zone.close()
