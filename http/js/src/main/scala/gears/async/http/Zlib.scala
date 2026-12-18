package gears.async.http

import gears.async.Async
import gears.async.Future

import java.io.ByteArrayOutputStream
import java.io.IOException
import scala.scalajs.js
import scala.scalajs.js.typedarray.*
import scala.util.Failure
import scala.util.Success

/** The platform's compression, here Node's `zlib`: see `ContentEncoding`, which is what uses it. Node's is of streams
  * that tell of what they made as it is made; each piece written is flushed, and what it came to is there when the
  * flush has been done.
  */
private[http] object Zlib:
  private val zlib = js.Dynamic.global.process.getBuiltinModule("node:zlib")
  private val SyncFlush = zlib.constants.Z_SYNC_FLUSH

  /** Bytes in, and the bytes they come to out, a piece at a time. */
  trait Coder:
    /** What `bytes` come to, with all that came before: everything that can be told of them so far. */
    def apply(bytes: Array[Byte])(using Async): Array[Byte]

    /** There is no more: what was still held back. For one that reads, it fails if the bytes were cut short. */
    def end()(using Async): Array[Byte]

    /** Frees what it holds, whether or not it was ended. It may be called more than once. */
    def close(): Unit

  private def buffer(bytes: Array[Byte]): js.Any =
    val array = bytes.toTypedArray
    js.Dynamic.global.Buffer.from(array.buffer, array.byteOffset, array.length)

  /** One of Node's streams, written and flushed a piece at a time. */
  private final class Streamed(make: () => js.Dynamic) extends Coder:
    private var stream: js.Dynamic | Null = null
    private val out = new ByteArrayOutputStream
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
          out.write(new Int8Array(data.buffer, data.byteOffset, data.length).toArray)
        val onError: js.Function1[js.Dynamic, Unit] = error =>
          if failure == null then failure = new IOException(s"What was compressed cannot be read: ${error.message}")
          settle()
        made.on("data", onData)
        made.on("error", onError)
        stream = made
      stream.nn

    /** Waits for `ask`, given what to call when it is done, and gives what the stream made meanwhile. */
    private def step(ask: (js.Dynamic, js.Function0[Unit]) => Unit)(using Async): Array[Byte] =
      val failed = failure
      if failed != null then throw failed
      val done = Future.Promise[Unit]()
      waiting = done
      val onDone: js.Function0[Unit] = () => settle()
      ask(open(), onDone)
      done.asFuture.await
      val made = out.toByteArray
      out.reset()
      made

    def apply(bytes: Array[Byte])(using Async): Array[Byte] =
      if bytes.isEmpty then Array.emptyByteArray
      else
        step { (stream, done) =>
          stream.write(buffer(bytes))
          stream.flush(SyncFlush, done)
        }

    def end()(using Async): Array[Byte] =
      // Ended, the stream says whether what it read was whole: its end, or an error.
      val made = step { (stream, done) =>
        stream.once("end", done)
        stream.end()
      }
      close()
      made

    def close(): Unit = if !closed then
      closed = true
      val opened = stream
      if opened != null then opened.destroy(): Unit

    /** Whether the stream has read its end: Node's passes over whatever is written to it after that. */
    def ended: Boolean =
      val opened = stream
      opened != null && opened.readableEnded.asInstanceOf[Boolean]

    /** How many of the bytes written to it the stream has read. */
    def taken: Long =
      val opened = stream
      if opened == null then 0L else opened.bytesWritten.asInstanceOf[Double].toLong

  /** Writes gzip, or deflate in zlib's wrapping, which is what HTTP calls `deflate`. */
  def compressor(gzip: Boolean): Coder =
    new Streamed(() => if gzip then zlib.createGzip() else zlib.createDeflate())

  /** Writes deflate with no wrapping, each piece flushed (`Z_SYNC_FLUSH`), over one window for as long as it is used: a
    * web socket's messages (RFC 7692). It is never ended, only closed. The window is of `bits` bits, 9 to 15.
    */
  def rawCompressor(bits: Int = 15): Coder =
    new Streamed(() => zlib.createDeflateRaw(js.Dynamic.literal(windowBits = bits)))

  /** Whether deflate can be written over a window smaller than the largest. */
  val windows = true

  /** Reads deflate with no wrapping, a piece at a time, over one window for as long as it is used. A piece that ends
    * the stream (a final block) ends the window too: what follows begins anew, in a stream of Node's of its own, as
    * Node's passes over what is written after an end.
    */
  def rawDecompressor(): Coder = new Coder:
    private var current: Streamed | Null = null
    private var fed = 0L // into the current stream
    private var closed = false

    def apply(bytes: Array[Byte])(using Async): Array[Byte] =
      val out = new ByteArrayOutputStream
      var rest = bytes
      while rest.nonEmpty do
        var stream = current
        if stream == null then
          stream = new Streamed(() => zlib.createInflateRaw())
          current = stream
          fed = 0
        out.write(stream(rest))
        if !stream.ended then
          fed += rest.length
          rest = Array.emptyByteArray
        else
          // How much of this piece it read before its end: the rest is the next stream's.
          val read = (stream.taken - fed).toInt
          stream.close()
          current = null
          if read <= 0 then throw new IOException("What was compressed cannot be read: it ends where it begins")
          rest = rest.drop(read)
      out.toByteArray

    def end()(using Async): Array[Byte] = Array.emptyByteArray

    def close(): Unit = if !closed then
      closed = true
      val stream = current
      if stream != null then stream.close()

  /** Reads gzip, deflate in zlib's wrapping, or deflate with none, which some servers send for it: told by how the
    * bytes begin. Gzip that follows gzip is read as more of the same.
    */
  def decompressor(): Coder = new Coder:
    private var held = Array.emptyByteArray // the first bytes, until there are the two that tell
    private var chosen: Coder | Null = null

    def apply(bytes: Array[Byte])(using Async): Array[Byte] =
      val coder = chosen
      if coder != null then coder(bytes)
      else
        held = held ++ bytes
        if held.length < 2 then Array.emptyByteArray
        else
          val first = held
          held = Array.emptyByteArray
          val gzip = (first(0) & 0xff) == 0x1f && (first(1) & 0xff) == 0x8b
          val wrapped = (first(0) & 0x0f) == 8 && (((first(0) & 0xff) << 8) | (first(1) & 0xff)) % 31 == 0
          val made = new Streamed(() =>
            if gzip then zlib.createGunzip() else if wrapped then zlib.createInflate() else zlib.createInflateRaw()
          )
          chosen = made
          made(first)

    def end()(using Async): Array[Byte] =
      val coder = chosen
      if coder != null then coder.end()
      else if held.isEmpty then Array.emptyByteArray // nothing at all is nothing compressed
      else throw new IOException("What was compressed cannot be read: it was cut short")

    def close(): Unit =
      val coder = chosen
      if coder != null then coder.close()
