package gears.streams.demos

import gears.async.Async
import gears.async.BufferedChannel
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.UnixAddress
import gears.async.io.UnixStreams
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection
import gears.async.streams.net.StreamServer
import gears.async.streams.net.tcp
import gears.async.streams.net.unix
import gears.io.demos.DemoIO.InvalidFrame
import gears.io.demos.GearsKeyValue.Store

import java.io.IOException

import language.experimental.captureChecking

/** `GearsKeyValue`'s pipelined key-value service, with each session two streams: one reads commands and executes them,
  * and the other writes their replies, each read's in one write. As in that demo they are joined by a bounded channel
  * of reply batches, and run at once (`concurrently`): when the channel is full the reader stops reading, which is the
  * back-pressure.
  *
  * Replies go back in the order of their commands, which is how a client matches them: the protocol has no request ids.
  * There is no isolation of names between sessions: they share the store and only a single command is atomic, so
  * another session's command on the same name, such as an increment of the same counter, may run between any two of
  * this one's.
  */
object GearsStreamKeyValue {

  /** Reply batches held for the writer before the session stops reading. */
  private inline val Backlog = 8

  /** How many commands the client sends in one write. */
  private inline val Burst = 256

  /** A stream that says something and emits nothing: put before a stream or after it (`++`), or what a failure's
    * handler goes on with.
    */
  private def report(message: String)(using support: StreamApp.IoSupport): Stream[Nothing] =
    Stream.evalSink(support.console.printLine(message))

  /** One client connection: its commands to their replies, until it ends or misbehaves. */
  private def session(client: Connection^, store: Store)(using
      support: StreamApp.IoSupport
  ): Stream[Nothing]^{client} = {
    // The reader and the writer, joined by a channel of reply batches with room for `Backlog` of them.
    val pending = BufferedChannel[Vector[String] | Stream.End.type](Backlog)
    val reading = client.reads
      .through(StreamFrames.decodeBatches()) // the commands each read completed
      .map(_.map(store.execute)) // replies in the order of their commands; no isolation from other sessions
      .through(Stream.toChannel(pending)) // no room: it stops reading
    val writing = Stream
      .fromChannel(pending)
      .through(StreamFrames.encodeBatch) // a batch's replies go out together
      .through(client.writes)
    // The writer is the stream, which ends when the reader has and all its replies have gone.
    writing
      .concurrently(reading)
      .handleErrorWith {
        // One misbehaving client must not take the server down; anything else is the server's own failure.
        case invalid: InvalidFrame => report(s"Invalid message size from client socket $client: ${invalid.length}")
        case e: IOException        => report(s"Client socket $client failed: ${e.getMessage}")
        case e                     => throw e
      } ++ report(s"Client socket $client has ended.") // and is closed once this stream has
  }

  /** Serves on an IP address. */
  def serve(address: IpSocketAddress)(using io: Io[IpStreams], async: Async^, support: StreamApp.IoSupport): Unit =
    serve(tcp.bind(address))

  /** Serves on a Unix socket path: the same server, bound another way. */
  def serve(address: UnixAddress)(using io: Io[UnixStreams], async: Async^, support: StreamApp.IoSupport): Unit =
    serve(unix.bind(address))

  private def serve(binding: Resource[StreamServer]^)(using async: Async^, support: StreamApp.IoSupport): Unit = {
    val store = new Store // shared by every session
    binding.use { server =>
      // Each connection as the stream of its session: closed when the session has ended.
      val sessions = server.accepts.map(_.stream(session(_, store)))
      (report("Key-value server is now listening for connections.") ++ sessions)
        .parJoin(server.connections)
        .foreachDrop
    }
  }

  /** Sets a counter, increments it `count` times, then reads it back, all pipelined: the commands go out as the replies
    * come in.
    */
  def run(address: IpSocketAddress, count: Int)(using
      io: Io[IpStreams],
      async: Async^,
      support: StreamApp.IoSupport
  ): Unit = run(tcp.connect(address), address.toString, count)

  /** The same client, connected to a Unix socket path. */
  def run(address: UnixAddress, count: Int)(using
      io: Io[UnixStreams],
      async: Async^,
      support: StreamApp.IoSupport
  ): Unit = run(unix.connect(address), address.toString, count)

  private def run(connecting: Resource[Connection], address: String, count: Int)(using
      async: Async^,
      support: StreamApp.IoSupport
  ): Unit = {
    import support.console.printLine
    require(count > 0, "count must be positive")
    val commands = "SET counter 0" +: Vector.fill(count)("INCR counter") :+ "GET counter"
    printLine(s"connection in progress to: $address")
    connecting.use { server =>
      val sending = Stream(commands.grouped(Burst).toSeq*)
        .through(StreamFrames.encodeBatch)
        .through(server.writes) ++ report(s"Pipelined ${commands.length} commands.")
      val receiving = Stream.evalSink {
        var received = 0
        var last = ""
        for reply <- server.reads.through(StreamFrames.decode()).take(commands.length) do
          received += 1
          last = reply
        if received < commands.length then
          throw new IOException(s"Server closed the connection after $received replies")
        printLine(s"Received $received replies; last reply: `$last`")
      }
      sending.merge(receiving).foreachDrop // both, to the end of each
    }
  }
}
