package gears.async.streams.net

import gears.async.Async
import gears.async.Semaphore
import gears.async.io.Io
import gears.async.io.StreamSockets
import gears.async.streams.Buffers
import gears.async.streams.ByteChunk
import gears.async.streams.ByteSink
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Owned
import gears.async.streams.Pipe
import gears.async.streams.Resource
import gears.async.streams.Stream

import java.io.IOException
import java.nio.ByteBuffer
import scala.concurrent.TimeoutException

import language.experimental.captureChecking

/** A connected stream socket: what the peer sends is read from it (`ByteSource`), until the peer's end, and what is
  * written to it goes to the peer (`ByteSink`), until its output is ended.
  */
trait Connection extends ByteSource with ByteSink:

  /** Ends the output: the peer reads what was written and then the end of the stream, while `reads` goes on. Done once,
    * however often it is asked for; the connection's close does it for one that did not. A write after it fails.
    */
  def endOfOutput()(using Async): Unit

object Connection:

  /** A connection over `socket`, which is acquired with it and released with it, reading into and writing from two of
    * `buffers`, held for as long as it is open.
    */
  def resource(using
      io: Io[StreamSockets]
  )(buffers: Buffers, socket: Resource[io.ops.Connection]): Resource[Connection] =
    Resource:
      // The socket first, so that it is closed whatever becomes of the rest, and after the buffers are given back.
      over(buffers, socket.acquire())

  /** A connection over `socket`, one a server accepted and owns: its taker's to use once as the socket is, and closed
    * with it. Its buffers are held while it is used.
    */
  private[net] def accepted(using
      io: Io[StreamSockets]
  )(buffers: Buffers, socket: Owned[io.ops.Connection]): Owned[Connection] =
    Owned:
      // The socket first, so that it is closed whatever becomes of the rest, and after the buffers are given back.
      over(buffers, socket.acquire())

  /** A connection over `sock`, which is the caller's to close, after this block's buffers are given back. */
  private def over(using
      io: Io[StreamSockets]
  )(buffers: Buffers, sock: io.ops.Connection^)(using o: Resource.Owner^, a: Async^): Connection^{o, sock} =
    // Two buffers for as long as the connection is open, one for each direction: an op is of one buffer, and each
    // direction has one op.
    val rbuf = buffers.borrowed.acquire()
    val wbuf = buffers.borrowed.acquire()
    val reader = ByteSource.reading(sock, rbuf, endsOnce = true)
    val writer = ByteSink.writing(sock, wbuf)
    new Connection {
      def readOrNull()(using Async): Chunk[Byte] | Null = reader.readOrNull()
      def write(bytes: Chunk[Byte])(using Async): Unit = writer.write(bytes)
      def endOfOutput()(using Async): Unit = writer.once(io.perform(io.ops.shutdownOutput(sock)))
    }

  /** How long a graceful close waits for the peer's end, by default. */
  private val Linger: scala.concurrent.duration.FiniteDuration = scala.concurrent.duration.FiniteDuration(2, "s")

  private def shutdownOutput(using io: Io[StreamSockets])(handle: io.ops.Connection^)(using Async^): Unit =
    io.perform(io.ops.shutdownOutput(handle))

  private[net] def closeGracefully(using
      io: Io[StreamSockets]
  )(handle: io.ops.Connection^, timeout: scala.concurrent.duration.FiniteDuration = Linger)(using
      Async^
  ): Unit =
    try {
      // The connection's own `endOfOutput` may have done this already, which some backends report as a failure: the
      // peer's end is waited for all the same.
      try shutdownOutput(handle)
      catch case _: IOException => ()
        // What the peer still sends is read and dropped. Allocated only now, and on the heap: most peers have ended.
      val scratch = ByteBuffer.allocate(1024)
      val read = io.ops.read(handle, scratch)
      val deadline = System.nanoTime() + timeout.toNanos
      var open = true
      while open do {
        val left = deadline - System.nanoTime()
        if left <= 0 then open = false
        else {
          scratch.clear()
          io.perform(read, scala.concurrent.duration.FiniteDuration(left, java.util.concurrent.TimeUnit.NANOSECONDS))
          open = scratch.position() > 0 // a read that adds nothing is the peer's end
        }
      }
    } catch {
      case _: IOException | _: TimeoutException => () // reset, or never ended: closed on all the same
    } finally io.perform(io.ops.close(handle))
