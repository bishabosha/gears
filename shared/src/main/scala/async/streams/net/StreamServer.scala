package gears.async.streams.net

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.Slot
import gears.async.io.StreamSockets
import gears.async.io.UnixAddress
import gears.async.streams.Buffers
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.uninterruptible

import java.io.IOException
import java.nio.ByteBuffer
import java.util.concurrent.CancellationException
import scala.concurrent.TimeoutException

sealed trait StreamServer:

  /** The buffers its connections read into and write from. */
  def buffers: Buffers

  /** How many connections it has buffers for, and so how many can be open at once: what a stage that serves them in
    * parallel (`parJoin`, `parEvalMap`) is given, so that neither waits on the other. With less, buffers are made that
    * are never used; with more, the stage's futures beyond this many have nothing to serve.
    */
  final def connections: Int = buffers.count / 2 // one buffer for each direction

  /** Where the server listens: with the port it got, if it asked for port 0. */
  def address: IpSocketAddress | UnixAddress

  /** The connections as they are accepted. A connection is closed when what is downstream is done with it: a stage that
    * works on it in a future of its own (`parEvalMap`, `parJoin`) keeps it open until that work ends.
    */
  def accepts: Stream[Connection]

object StreamServer:
  def resource(using
      io: Io[StreamSockets]
  )(
      buffers: Resource[Buffers],
      listener: Resource[io.ops.Listener]
  ): Resource[StreamServer] = Resource:
    // Acquired first, so released last: once the listener is closed and no connection holds a buffer of them.
    val b = buffers.acquire()
    val l = listener.acquire()
    new StreamServer:
      val buffers: Buffers = b
      def address: IpSocketAddress | UnixAddress = io.ops.localAddress(l)
      def accepts: Stream[Connection] =
        Stream
          .withEmitter[Resource[Connection]] { emit =>
            val accepted = gears.async.io.Slot[Array[io.ops.Connection]]()
            val accept = io.ops.acceptAll(l, accepted, max = 64)
            var failures = 0 // accepts that have failed since one last succeeded
            while true do // ended by its failure, or by cancellation
              val conns: Array[io.ops.Connection] | Null =
                try
                  io.perform(accept)
                  failures = 0
                  accepted.clear()
                catch
                  // A failed accept is most often of the moment: a connection that was gone before it was taken, or
                  // no descriptors left until some are closed. So it is tried again, after a pause that grows, and
                  // only one that keeps failing is the server's failure.
                  case e: IOException =>
                    failures += 1
                    if failures > AcceptRetries then throw e
                    io.sleep(math.min(AcceptPauseMillis << (failures - 1), MaxAcceptPauseMillis))
                    null
              // Each connection is its resource's once emitted, to be closed by whoever acquired it. If the stream
              // ends before the rest of them are emitted, they are no one's: they are closed here.
              var next = 0
              val length = if conns == null then 0 else conns.length
              try
                while next < length do
                  val conn = conns(next)
                  next += 1
                  val sock = Resource.of(conn)(closeGracefully(_))
                  emit(Connection.resource(this, sock))
              finally
                while next < length do
                  val conn = conns(next)
                  next += 1
                  try uninterruptible(io.perform(io.ops.close(conn)))
                  catch case _: IOException | _: CancellationException => ()
          }
          .flatMap(Stream.resource)

  /** How many accepts may fail one after another before the server fails with the last of their failures, and how long
    * it pauses after the first of them: twice as long after each, up to the most.
    */
  private inline val AcceptRetries = 10
  private inline val AcceptPauseMillis = 10L
  private inline val MaxAcceptPauseMillis = 1000L

  /** How long a graceful close waits for the peer's end, by default. */
  private val Linger: scala.concurrent.duration.FiniteDuration = scala.concurrent.duration.FiniteDuration(2, "s")

  private def shutdownOutput(using io: Io[StreamSockets])(handle: io.ops.Connection)(using Async): Unit =
    io.perform(io.ops.shutdownOutput(handle))

  private def closeGracefully(using
      io: Io[StreamSockets]
  )(handle: io.ops.Connection, timeout: scala.concurrent.duration.FiniteDuration = Linger)(using
      Async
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
