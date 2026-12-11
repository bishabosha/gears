package gears.async.streams.net

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.Slot
import gears.async.io.StreamSockets
import gears.async.io.UnixAddress
import gears.async.streams.Buffers
import gears.async.streams.Owned
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.uninterruptible

import java.io.IOException
import java.util.concurrent.CancellationException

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

  /** The connections as they are accepted, each its taker's to `use`, once: it is closed when that is done. One that is
    * never used is closed with the server.
    * {{{
    * server.accepts.parEvalSink(server.connections)(_.use(serve))
    * }}}
    */
  def accepts: Stream[Owned[Connection]]

object StreamServer:

  /** A server on the listener the op `listen` makes, given the slot the listener is put in, which is what differs
    * between one kind of stream socket and another: with buffers of its own for `connections` connections at once.
    */
  private[net] def listening(using
      io: Io[StreamSockets],
      support: StreamApp.IoSupport
  )(
      connections: Int,
      bufferSize: Int
  )(listen: Slot[io.ops.Listener] => io.Op): Resource[StreamServer] =
    val buffers = Resource:
      Buffers(bufferSize, 2 * connections)(support.buffers.acquire()) // a connection holds one for each direction
    val listener = Resource.bracket {
      val slot = Slot[io.ops.Listener]
      io.perform(listen(slot))
      val listener = slot.clear()
      support.console.printLine(s"Socket $listener is now listening for connections.")
      listener
    }(listener => io.perform(io.ops.close(listener)))
    resource(buffers, listener)

  def resource(using
      io: Io[StreamSockets]
  )(
      buffers: Resource[Buffers],
      listener: Resource[io.ops.Listener]
  ): Resource[StreamServer] = Resource:
    // Acquired first, so released last: once the listener is closed and no connection holds a buffer of them.
    val b = buffers.acquire()
    val l = listener.acquire()
    // Where a connection that was accepted and never used is closed: with the server.
    val home = summon[Resource.Owner]
    new StreamServer:
      val buffers: Buffers = b
      def address: IpSocketAddress | UnixAddress = io.ops.localAddress(l)
      def accepts: Stream[Owned[Connection]] =
        Stream
          .withEmitter[Owned[Connection]] { emit =>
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
              // Each connection is its taker's once emitted, closed by its `use`, or with the server if it is never
              // used. If the stream ends before the rest of them are emitted, they are no one's: they are closed here.
              var next = 0
              val length = if conns == null then 0 else conns.length
              try
                while next < length do
                  val conn = conns(next)
                  next += 1
                  // Closed gracefully after its use, and as it is if it is never used.
                  val socket = Owned.opened(conn)(Connection.closeGracefully(conn))(
                    try io.perform(io.ops.close(conn))
                    catch case _: IOException | _: CancellationException => ()
                  )(using home)
                  emit(Connection.accepted(buffers, socket))
              finally
                while next < length do
                  val conn = conns(next)
                  next += 1
                  try uninterruptible(io.perform(io.ops.close(conn)))
                  catch case _: IOException | _: CancellationException => ()
          }

  /** How many accepts may fail one after another before the server fails with the last of their failures, and how long
    * it pauses after the first of them: twice as long after each, up to the most.
    */
  private inline val AcceptRetries = 10
  private inline val AcceptPauseMillis = 10L
  private inline val MaxAcceptPauseMillis = 1000L
