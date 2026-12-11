package gears.async.streams.net

import gears.async.Async
import gears.async.Semaphore
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.Slot
import gears.async.io.StreamSockets
import gears.async.io.UnixAddress
import gears.async.streams.Buffers
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.streams.StreamApp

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

  /** A connection of the server's: accepted as it is acquired, a new one each time, and closed when it is released.
    * Nothing is accepted for one that is never acquired, and what clients have connected meanwhile waits with the
    * system. Any number may be acquired at once, from any future: they take the connections in turn.
    * {{{
    * server.accept.use(serve) // serves one client
    * }}}
    */
  def accept: Resource[Connection]

  /** `accept`, again and again, without end: what a server that runs until it is stopped serves, each in a stage that
    * runs them in parallel, which accepts as many at once as it runs.
    * {{{
    * server.accepts.map(_.stream(serve)).parJoin(server.connections)
    * server.accepts.parEvalSink(server.connections)(_.use(serve))
    * }}}
    */
  final def accepts: Stream[Resource[Connection]] = Stream(accept).repeat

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
    // The listener's connections are taken a batch at a time, in one op each time it is ready, which keeps its queue
    // from filling under a burst. Those acquiring take turns at it: whose turn it is takes one that is waiting here,
    // or accepts a batch, takes its first and leaves the rest here for the turns after. So `waiting`, the slot and the
    // op are only ever used by whoever has the turn.
    val turn = Semaphore(1)
    val waiting = java.util.ArrayDeque[io.ops.Connection]()
    val accepted = Slot[Array[io.ops.Connection]]()
    val acceptAll = io.ops.acceptAll(l, accepted, max = 64)
    // What was accepted and never taken is closed with the server, before its listener is.
    Resource.onRelease:
      var conn = waiting.poll()
      while conn != null do
        try io.perform(io.ops.close(conn))
        catch case _: IOException | _: CancellationException => ()
        conn = waiting.poll()

    def keep(conns: Array[io.ops.Connection], from: Int): Unit =
      var i = from
      while i < conns.length do
        waiting.add(conns(i))
        i += 1

    def next()(using Async): io.ops.Connection =
      val mine = turn.acquire()
      try
        var conn = waiting.poll()
        var failures = 0 // accepts that have failed since one last succeeded
        while conn == null do
          try
            io.perform(acceptAll)
            failures = 0
            val conns = accepted.clear()
            conn = conns(0)
            keep(conns, from = 1)
          catch
            // A failed accept is most often of the moment: a connection that was gone before it was taken, or no
            // descriptors left until some are closed. So it is tried again, after a pause that grows, and only one
            // that keeps failing is the failure of whoever is acquiring.
            case e: IOException =>
              failures += 1
              if failures > AcceptRetries then throw e
              io.sleep(math.min(AcceptPauseMillis << (failures - 1), MaxAcceptPauseMillis))
            // Cancelled, or failed otherwise: if the op had accepted all the same, those are kept for the next turn.
            case e: Throwable =>
              try keep(accepted.clear(), from = 0)
              catch case _: IllegalStateException => ()
              throw e
        conn.nn
      finally mine.release()

    new StreamServer:
      val buffers: Buffers = b
      def address: IpSocketAddress | UnixAddress = io.ops.localAddress(l)
      // The socket first, so that it is closed whatever becomes of the rest, and after its buffers are given back.
      val accept: Resource[Connection] =
        Connection.resource(buffers, Resource.bracket(next())(Connection.closeGracefully(_)))

  /** How many accepts may fail one after another before the server fails with the last of their failures, and how long
    * it pauses after the first of them: twice as long after each, up to the most.
    */
  private inline val AcceptRetries = 10
  private inline val AcceptPauseMillis = 10L
  private inline val MaxAcceptPauseMillis = 1000L
