package gears.streams.demos

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.UnixAddress
import gears.async.io.UnixStreams
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp
import gears.async.streams.net.unix

/** `GearsStreamServerSocket`'s client, a stream too: it connects, sends one framed request and prints the framed reply.
  * The request goes out through the framing to the connection's bytes out, as the reply comes in from its bytes in
  * through the framing; the connection is closed when both are done.
  */
object GearsStreamSocket {
  val Request = "Hello from the gears stream socket demo!\n"

  /** Talks to a server at an IP address. */
  def run(address: IpSocketAddress, message: String)(using
      io: Io[IpStreams],
      async: Async,
      support: StreamApp.IoSupport
  ): Unit = run(tcp.connect(address), message)

  /** Talks to a server at a Unix socket path: the same client, connected another way. */
  def run(address: UnixAddress, message: String)(using
      io: Io[UnixStreams],
      async: Async,
      support: StreamApp.IoSupport
  ): Unit = run(unix.connect(address), message)

  private def run(connecting: Resource[Connection], message: String)(using
      async: Async,
      support: StreamApp.IoSupport
  ): Unit = {
    import support.console.printLine
    Stream
      .resource(connecting)
      .flatMap { server =>
        val request = Stream(message).through(StreamFrames.encode).through(server.writes)
        val reply = server.reads
          .through(StreamFrames.decode())
          .take(1)
          .evalSink(reply => printLine(s"Received message: `$reply`"))
        reply.concurrently(request) // the request goes out as the reply is awaited
      }
      .foreachDrop
  }
}
