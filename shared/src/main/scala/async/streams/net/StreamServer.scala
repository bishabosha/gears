package gears.async.streams.net

import gears.async.Async
import gears.async.CancelSignal
import gears.async.CancelSource
import gears.async.Semaphore
import gears.async.io.ClosedChannelException
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.Slot
import gears.async.io.StreamSockets
import gears.async.io.UnixAddress
import gears.async.streams.Buffers
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.made
import gears.async.uninterruptible

import java.io.IOException
import java.util.concurrent.CancellationException

import language.experimental.captureChecking

sealed trait StreamServer:

  /** How many connections it has buffers for, and so how many can be open at once: what a stage that serves them in
    * parallel (`parJoin`, `parEvalMap`) is given, so that neither waits on the other. With less, buffers are made that
    * are never used; with more, the stage's futures beyond this many have nothing to serve.
    */
  def connections: Int

  /** Where the server listens: with the port it got, if it asked for port 0. */
  def address: IpSocketAddress | UnixAddress

  /** As `accept`, in any scope: for who has it that the scope ends no later than the server's. */
  private[net] def take()(using s: Scope^, a: Async^): Connection^{s, this}

  /** Listens no more, from here on: a client that connects then is refused, where it would have waited with the system
    * for an accept that was never to come. The connections that were accepted are not touched, nor what they read into;
    * an accept after this fails, and so does one that is waiting for a client. It is what a server that is stopping
    * does first, and its scope does at its end.
    */
  def unlisten()(using Async^): Unit

  /** The server's work, without end: streams, each of which accepts a connection when it is run, is the stream `serve`
    * makes of it, and closes it when that is over. What a server that runs until it is stopped joins, as many at once
    * as it has connections for, which accepts that many at once:
    * {{{
    * server.sessions(serve).parJoin(server.connections)
    * }}}
    */
  final def sessions[B, C^](
      serve: (c: Connection^) ->{C} Stream[B]^{c, C}
  ): Stream[Stream[B]^{this, C}]^{this, C} =
    Stream(Stream.scoped(serve(take()))).repeat

  /** The server's work until `shutdown` is cancelled, and then what is left of it: no more connections are accepted
    * from there, those that wait to accept one end with none, and the streams of the connections that were accepted run
    * to their own ends. So joined, the server's stream ends once the last of its clients is served:
    * {{{
    * server.sessions(serve, shutdown).parJoin(server.connections).until(shutdown, grace = 10.seconds)
    * }}}
    * where the `until` stops those that are not done in time. What `serve` makes may look at `shutdown` itself, to end
    * sooner: a connection that is kept between one request and the next is one nobody waits on.
    */
  final def sessions[B, C^](
      serve: (c: Connection^) ->{C} Stream[B]^{c, C},
      shutdown: CancelSignal
  ): Stream[Stream[B]^{this, C}]^{this, C} =
    val session: Stream[B]^{this, C} = Stream.scoped {
      // The accept alone is what the request stops. A connection accepted as it came is closed with the scope.
      val accepted =
        try shutdown.interrupts(take())
        // A server that is stopping may have stopped listening (`unlisten`) as this went to accept.
        catch case _: IOException if shutdown.isCancelled => None
      accepted match
        case Some(connection) => serve(connection)
        case None             => Stream.empty
    }
    Stream(session).repeat.takeWhile(_ => !shutdown.isCancelled)

object StreamServer:

  extension [Y^](server: StreamServer^{Y})

    /** The next connection of the server's: accepted now, waiting for a client if none has connected, and closed when
      * the scope it is accepted in ends. What clients connect while nobody accepts waits with the system. Any number of
      * futures may accept at once: they take the connections in turn.
      * {{{
      * Scope(serve(server.accept())) // serves one client
      * }}}
      * The scope is the server's or one within it, and is the one it is called in: the connection reads into the
      * server's buffers, so it is closed before the server is: see `StreamClient.connect`.
      */
    def accept[X^ >: Y]()(using s: (Scope { type C = X })^, a: Async^): Connection^{s, server} = server.take()

  /** A server on the listener the op `listen` makes, given the slot the listener is put in, which is what differs
    * between one kind of stream socket and another: with buffers of its own for `connections` connections at once.
    */
  private[net] def listening(using
      io: Io[StreamSockets],
      support: StreamApp.IoSupport
  )(
      connections: Int,
      bufferSize: Int
  )(listen: Slot[io.ops.Listener] -> io.Op)(using s: Scope^, a: Async^): StreamServer^{s} = Scope.extend:
    // First, so freed last: once the listener is closed and no connection holds a buffer of them. A connection holds
    // one for each direction.
    val pool = Buffers.open(bufferSize, sets = connections, perSet = 2)(support.buffers())
    // Whether it still listens, and where it did when it stopped: both the turn's. It is closed when the server is told
    // to listen no more, or else with the scope.
    var listening = true
    var listened: IpSocketAddress | UnixAddress | Null = null
    val listener = Scope.bracket(made(listen))(it => if listening then io.perform(io.ops.close(it)))
    // The listener's connections are taken a batch at a time, in one op each time it is ready, which keeps its queue
    // from filling under a burst. Those acquiring take turns at it: whose turn it is takes one that is waiting here,
    // or accepts a batch, takes its first and leaves the rest here for the turns after. So `waiting`, the slot and the
    // op are only ever used by whoever has the turn.
    val turn = Semaphore(1)
    val accepted = Slot[Array[io.ops.Connection]]()
    val acceptAll = io.ops.acceptAll(listener, accepted, max = 64)
    // What was accepted and never taken waits here, and is closed with the server: nobody accepts by then, the futures
    // begun since being over.
    val waiting = Scope.bracket(java.util.ArrayDeque[io.ops.Connection]()): waiting =>
      while !waiting.isEmpty do
        try io.perform(io.ops.close(waiting.poll()))
        catch case _: IOException | _: CancellationException => ()

    def keep(conns: Array[io.ops.Connection], from: Int): Unit =
      var i = from
      while i < conns.length do
        waiting.add(conns(i))
        i += 1

    // Cancelled once it is to listen no more: whoever has the turn then waits for no client.
    val unlistened = CancelSource()

    def next()(using Async^): io.ops.Connection =
      turn.withPermit:
        if unlistened.signal.isCancelled then listensNoMore()
        var conn = waiting.poll()
        var failures = 0 // accepts that have failed since one last succeeded
        while conn == null do
          try
            // Where it is stopped as the op had accepted all the same, those wait here, to be closed with the server.
            if unlistened.signal.interrupts(io.perform(acceptAll)).isEmpty then
              try keep(accepted.clear(), from = 0)
              catch case _: IllegalStateException => ()
              listensNoMore()
            failures = 0
            val conns = accepted.clear()
            conn = conns(0)
            keep(conns, from = 1)
          catch
            // Of a listener that is closed, for good.
            case e: ClosedChannelException => throw e
            case e: ListensNoMore          => throw e
            // A failed accept is most often of the moment: a connection that was gone before it was taken, or no
            // descriptors left until some are closed. So it is tried again, after a pause that grows, and only one
            // that keeps failing is the failure of whoever is acquiring.
            case e: IOException =>
              failures += 1
              if failures > AcceptRetries then throw e
              val pause = math.min(AcceptPauseMillis << (failures - 1), MaxAcceptPauseMillis)
              if unlistened.signal.interrupts(io.sleep(pause)).isEmpty then listensNoMore()
            // Cancelled, or failed otherwise: if the op had accepted all the same, those are kept for the next turn.
            case e: Throwable =>
              try keep(accepted.clear(), from = 0)
              catch case _: IllegalStateException => ()
              throw e
        conn.nn

    new StreamServer:
      private val buffers: Buffers^{pool} = pool
      def connections: Int = buffers.sets
      def address: IpSocketAddress | UnixAddress =
        val was = listened
        if was != null then was else io.ops.localAddress(listener)
      // With the turn, so that no accept is under way on what is closed: one that waits for a client is stopped.
      def unlisten()(using Async^): Unit =
        unlistened.cancel()
        turn.withPermit:
          if listening then
            listened = io.ops.localAddress(listener)
            listening = false
            // Whoever is cancelled as they ask for it has it closed all the same: it is the only one who will.
            uninterruptible(io.perform(io.ops.close(listener)))
      private[net] def take()(using s: Scope^, a: Async^): Connection^{s, this} = Connection.opened(buffers)(next())

  /** What an accept of a server that was told to listen no more fails with. */
  private final class ListensNoMore extends IOException("The server listens no more")
  private def listensNoMore(): Nothing = throw new ListensNoMore

  /** How many accepts may fail one after another before the server fails with the last of their failures, and how long
    * it pauses after the first of them: twice as long after each, up to the most.
    */
  private inline val AcceptRetries = 10
  private inline val AcceptPauseMillis = 10L
  private inline val MaxAcceptPauseMillis = 1000L
