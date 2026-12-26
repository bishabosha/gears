package gears.async.streams.net

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.StreamSockets
import gears.async.io.UnixAddress
import gears.async.streams.Buffers
import gears.async.streams.ByteChunk
import gears.async.streams.ByteSink
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.Turns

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
  def endOfOutput()(using Async^): Unit

  /** Gives the connection up: when its scope ends it is closed at once, and not as one whose peer is still to be told
    * its end and heard to its own, which is how it is closed otherwise, and takes as long as the peer does, up to a
    * limit. For a connection whose peer is no longer of interest: one that is left in the middle of what it sends, or
    * that has not answered in time. What was written and has not reached the peer may never do so, and a peer that is
    * still sending is told so by a reset. The connection can be read and written until its scope ends, as before.
    */
  def abandon(): Unit

  /** Gives the connection up as `abandon` does, and has the peer told that it was cut: when its scope ends it is closed
    * with a reset, and the peer's reads and writes fail from then on, where an end would say that what the peer was
    * sent is all there is. For a connection on which something was begun and cannot be finished: half of a response,
    * whose other half is not coming. What was written and has not reached the peer is dropped. A Unix connection has no
    * reset to send, and is closed at once, as one that is abandoned is.
    */
  def reset(): Unit

  /** The address this end of the connection is bound to. Fails with an `IOException` once the connection is closed. */
  def localAddress: IpSocketAddress | UnixAddress

  /** The address of the peer: the one connected to, or of a connection accepted, the client's. Fails with an
    * `IOException` once the connection is closed.
    */
  def peerAddress: IpSocketAddress | UnixAddress

  /** Gives each read of the connection from here on `limit` to have something in, or no limit, with `null`, which is
    * how a connection begins: a read that has nothing by then fails with a `TimeoutException`, having read nothing, and
    * the connection is as it was. For a peer that is waited on only so long: a server for its answer, by a client. It
    * is the read's own time, of the backend's, and costs nothing while reads have something.
    */
  def readWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit

  /** Gives the reads of the connection from here on until `nanoTime`, on `System.nanoTime`'s clock, between them: for
    * an exchange of several reads that has a time for the whole of it, as a handshake has, which a peer that sends a
    * little at a time would otherwise draw out. A read with nothing by then, or begun after, fails with a
    * `TimeoutException`, the connection as it was. `readWithin` takes it back, with a limit or with `null`.
    */
  def readUntil(nanoTime: Long): Unit

  /** Gives the connection `limit` to take something of what is being written, each time it is offered some, or no
    * limit, with `null`, which is how a connection begins: for a peer that has stopped reading, which is otherwise
    * waited on for as long as it likes. It is not a time for the whole of a write, which may be as long as the peer
    * goes on taking it.
    *
    * A write that the connection takes nothing of in that time fails with a `TimeoutException`. Unlike a read, part of
    * it may have gone: the connection is no longer one to write to, and is reset when it is closed, so that the peer
    * does not read what it has as the whole.
    */
  def writeWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit

  /** What `writeWithin` gave it last, or `null`, also where that is not known: for who would give it a time only where
    * it has none.
    */
  private[async] def writeLimit: scala.concurrent.duration.FiniteDuration | Null = null

object Connection:

  /** A connection over the socket `open` opens, closed gracefully when the scope ends, reading into and writing from
    * two of `buffers`, held until then.
    */
  private[net] def opened(using
      io: Io[StreamSockets]
  )(buffers: Buffers^)(open: => io.ops.Connection)(using s: Scope^, a: Async^): Connection^{s, buffers} =
    Scope.extend:
      // The socket first, so that it is closed whatever becomes of the rest, and after the buffers are given back.
      // How it is to be closed: 0 as one whose peer is told its end and heard to its own, 1 at once, 2 with a reset.
      val leaving = java.util.concurrent.atomic.AtomicInteger(0)
      val reads = Turns() // whose turn it is to read: closing it takes one too
      val sock = Scope.bracket(open) { sock =>
        leaving.get() match
          case 0 => closeGracefully(sock, reads)
          case 1 => io.perform(io.ops.close(sock))
          case _ =>
            try io.ops.resetOnClose(sock)
            catch case _: IOException => () // gone already: closed all the same
            io.perform(io.ops.close(sock))
      }
      over(buffers, sock, reads, how => leaving.accumulateAndGet(how, math.max(_, _)): Unit)

  /** A connection over `sock`, which is the caller's to close, after this scope's buffers are given back. */
  private def over(using
      io: Io[StreamSockets]
  )(buffers: Buffers^, sock: io.ops.Connection^, reads: Turns, leaving: Int -> Unit)(using
      o: Scope^,
      a: Async^
  ): Connection^{o, sock, buffers} =
    // Two buffers for as long as the connection is open, one for each direction: an op is of one buffer, and each
    // direction has one op. Taken together: of two connections with one each, neither would ever have its other.
    val (forReads, forWrites) = buffers.holdTwo(reads, Turns())
    val reader = ByteSource.reading(sock, forReads, endsOnce = true)
    val writer = ByteSink.writing(sock, forWrites)
    new Connection {
      def readOrNull()(using Async^): Chunk[Byte] | Null = reader.readOrNull()
      def write(bytes: Chunk[Byte])(using Async^): Unit =
        try writer.write(bytes)
        catch
          case e: java.util.concurrent.TimeoutException =>
            leaving(2)
            throw e
      override private[async] def readBuffer(f: ByteBuffer^ => Unit)(using Async^): Boolean = reader.readBuffer(f)
      override private[async] def writeBuffer(src: ByteBuffer^)(using Async^): Unit =
        try writer.writeBuffer(src)
        catch
          case e: java.util.concurrent.TimeoutException =>
            leaving(2)
            throw e
      @volatile private var writesHave: scala.concurrent.duration.FiniteDuration | Null = null
      def writeWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit =
        writesHave = limit
        writer.within(limit)
      override private[async] def writeLimit: scala.concurrent.duration.FiniteDuration | Null = writesHave
      def endOfOutput()(using Async^): Unit = writer.once(io.perform(io.ops.shutdownOutput(sock)))
      def abandon(): Unit = leaving(1)
      def reset(): Unit = leaving(2)
      def localAddress: IpSocketAddress | UnixAddress = io.ops.localAddress(sock)
      def peerAddress: IpSocketAddress | UnixAddress = io.ops.peerAddress(sock)
      def readWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = reader.within(limit)
      def readUntil(nanoTime: Long): Unit = reader.until(nanoTime)
    }

  /** How long a graceful close waits for the peer's end, by default. */
  private val Linger: scala.concurrent.duration.FiniteDuration = scala.concurrent.duration.FiniteDuration(2, "s")

  private def shutdownOutput(using io: Io[StreamSockets])(handle: io.ops.Connection^)(using Async^): Unit =
    io.perform(io.ops.shutdownOutput(handle))

  private[net] def closeGracefully(using
      io: Io[StreamSockets]
  )(handle: io.ops.Connection^, reads: Turns, timeout: scala.concurrent.duration.FiniteDuration = Linger)(using
      Async^
  ): Unit =
    try {
      // The connection's own `endOfOutput` may have done this already, which some backends report as a failure: the
      // peer's end is waited for all the same.
      try shutdownOutput(handle)
      catch case _: IOException => ()
      val deadline = System.nanoTime() + timeout.toNanos
      // A read that is under way still, begun by one who does not end with the scope, is waited for: it has what the
      // peer sends next, or its end, and none begins after it.
      val mine = reads.takeWithin(timeout)
      if mine != null then
        try
          // What the peer still sends is read and dropped. Allocated only now, and on the heap: most peers have ended.
          val scratch = ByteBuffer.allocate(1024)
          val read = io.ops.read(handle, scratch)
          var open = true
          while open do {
            val left = deadline - System.nanoTime()
            if left <= 0 then open = false
            else {
              scratch.clear()
              io.perform(
                read,
                scala.concurrent.duration.FiniteDuration(left, java.util.concurrent.TimeUnit.NANOSECONDS)
              )
              open = scratch.position() > 0 // a read that adds nothing is the peer's end
            }
          }
        finally reads.done(mine)
    } catch {
      case _: IOException | _: TimeoutException => () // reset, or never ended: closed on all the same
    } finally io.perform(io.ops.close(handle))
