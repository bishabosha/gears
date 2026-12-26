package gears.async.http

import gears.async.Async
import gears.async.Future
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.uninterruptible

import java.io.IOException
import scala.scalajs.js
import scala.scalajs.js.typedarray.*
import scala.util.Failure
import scala.util.Success

/** The platform's deflate, here Node's `zlib`, and its CRC-32: all of compression that is a platform's. How what is
  * compressed is laid out around them is in `Compressed`. Node's is of streams that tell of what they made as it is
  * made; each piece written is flushed, and what it came to is there when the flush has been done.
  */
private[http] object Zlib:
  private val zlib = js.Dynamic.global.process.getBuiltinModule("node:zlib")
  private val SyncFlush = zlib.constants.Z_SYNC_FLUSH

  /** Bytes in, and the bytes they come to out, a piece at a time. */
  trait Coder:
    /** What `bytes` come to, with all that came before: everything that can be told of them so far. One that reads
      * reads no further than the end of what was compressed.
      */
    def apply(bytes: Array[Byte])(using Async): Chunk[Byte]

    /** There is no more. Of one that writes, this is what was still held back; one that reads fails, with an
      * `IOException`, if it has not read the end of what was compressed.
      */
    def end()(using Async): Chunk[Byte]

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

  private def buffer(bytes: Array[Byte]): js.Any =
    val array = bytes.toTypedArray
    js.Dynamic.global.Buffer.from(array.buffer, array.byteOffset, array.length)

  /** One of Node's streams, written and flushed a piece at a time. */
  private final class Streamed(make: () => js.Dynamic, sumIn: Boolean = false, sumOut: Boolean = false) extends Coder:
    private var crc: js.Any = 0

    override def sum: Long = crc.asInstanceOf[Double].toLong

    private var stream: js.Dynamic | Null = null
    private var out = Chunk.empty[Byte]
    private var fed = 0L // how much was written to it before the piece it was last given
    private var rest = 0
    private var failure: Throwable | Null = null
    private var waiting: Future.Promise[Unit] | Null = null
    private var closed = false

    private def settle(): Unit =
      val waiter = waiting
      if waiter != null then
        waiting = null
        val failed = failure
        waiter.complete(if failed == null then Success(()) else Failure(failed)): Unit

    private def open(): js.Dynamic =
      if stream == null then
        val made = make()
        val onData: js.Function1[Uint8Array, Unit] = data =>
          if sumOut then crc = zlib.crc32(data, crc)
          out = out ++ ByteChunk.wrap(new Int8Array(data.buffer, data.byteOffset, data.length).toArray)
        val onError: js.Function1[js.Dynamic, Unit] = error =>
          if failure == null then failure = new IOException(s"What was compressed cannot be read: ${error.message}")
          settle()
        made.on("data", onData)
        made.on("error", onError)
        stream = made
      stream.nn

    /** Waits for `ask`, given what to call when it is done, and gives what the stream made meanwhile. It is waited for
      * also where whoever waits is cancelled, as where compressing is a call that returns: it takes no longer than the
      * work, and one that was left would end the wait for the piece after it, with that one's bytes yet to come.
      */
    private def step(ask: (js.Dynamic, js.Function0[Unit]) => Unit)(using Async): Chunk[Byte] =
      val failed = failure
      if failed != null then throw failed
      val done = Future.Promise[Unit]()
      waiting = done
      val onDone: js.Function0[Unit] = () => settle()
      ask(open(), onDone)
      uninterruptible(done.asFuture.await)
      val made = out
      out = Chunk.empty
      made

    def apply(bytes: Array[Byte])(using Async): Chunk[Byte] =
      if bytes.isEmpty then Chunk.empty
      else
        val piece = buffer(bytes)
        if sumIn then crc = zlib.crc32(piece, crc)
        val made = step { (stream, done) =>
          stream.write(piece)
          stream.flush(SyncFlush, done)
        }
        // How much of this piece it read before its end, where it read that: Node's passes over the rest.
        if ended then rest = bytes.length - (taken - fed).toInt
        else fed += bytes.length
        made

    def end()(using Async): Chunk[Byte] =
      // Ended, the stream says whether what it read was whole: its end, or an error.
      val made = if ended then Chunk.empty[Byte]
      else
        step { (stream, done) =>
          stream.once("end", done)
          stream.end()
        }
      close()
      made

    def close(): Unit = if !closed then
      closed = true
      val opened = stream
      if opened != null then opened.destroy(): Unit

    /** Whether the stream has read its end: Node's passes over whatever is written to it after that. It knows of an end
      * that the bytes it was given ended with only when it is given more, or is ended.
      */
    override def ended: Boolean =
      val opened = stream
      opened != null && opened.readableEnded.asInstanceOf[Boolean]

    override def left: Int = rest

    /** How many of the bytes written to it the stream has read. */
    private def taken: Long =
      val opened = stream
      if opened == null then 0L else opened.bytesWritten.asInstanceOf[Double].toLong

  /** Writes deflate, in zlib's wrapping if `wrapped` and in none if not, each piece flushed (`Z_SYNC_FLUSH`), over one
    * window for as long as it is used. The window is of `bits` bits, 9 to 15.
    */
  def deflater(bits: Int = 15, wrapped: Boolean = false, summed: Boolean = false): Coder =
    val options = js.Dynamic.literal(windowBits = bits)
    new Streamed(() => if wrapped then zlib.createDeflate(options) else zlib.createDeflateRaw(options), sumIn = summed)

  /** Whether deflate can be written over a window smaller than the largest. */
  val windows = true

  /** Reads deflate, in zlib's wrapping if `wrapped` and in none if not, to its end. */
  def inflater(wrapped: Boolean = false, summed: Boolean = false): Coder =
    new Streamed(() => if wrapped then zlib.createInflate() else zlib.createInflateRaw(), sumOut = summed)
