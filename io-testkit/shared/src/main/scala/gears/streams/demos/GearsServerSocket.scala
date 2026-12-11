package gears.streams.demos

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.UnixAddress
import gears.async.io.UnixStreams
import gears.async.streams.Binary
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.Text
import gears.async.streams.net.Connection
import gears.async.streams.net.StreamServer
import gears.async.streams.net.tcp
import gears.async.streams.net.unix
import gears.io.demos.DemoIO

import java.io.EOFException
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

import language.experimental.captureChecking
import DemoIO.FrameParser

/** An echo server. The acceptor is a loop, and each connection is its own future whose state machine is now plain
  * sequential code.
  */
object GearsServerSocket {
  private val Response = "Just pinging back!\n"

  /** Reads a length-framed request, a read at a time, and replies with a framed response. The connection is closed
    * gracefully once this returns, so that the client reads the whole reply however the request ended.
    */
  private def serve(client: Connection^)(using async: Async^, support: StreamApp.IoSupport): Unit = {
    import support.console.printLine
    try {
      // The request, read exactly to its frame's end: whatever the client sent after it stays unread.
      // A read hands over a chunk of whatever size arrived, so the frame is reassembled from them: `FrameReader`
      // is for reads made into its own buffer, whose limit it sets to exactly what it wants next.
      val parser = new FrameParser
      var request: String | Null = null
      while request == null do {
        client.read() match
          case None =>
            throw new EOFException("Unexpected EOF") // the peer ended before the frame did
          case Some(value) =>
            parser.feed(ByteBuffer.wrap(value.toArray))
            request = parser.next()
      }
      printLine(s"Client socket $client sent: `$request`")
      val body = Text.encode(Response, StandardCharsets.UTF_8)
      client.write(Binary.encodeInt(body.size) ++ body) // returns once it is written, or fails as the write did
    } catch {
      case invalid: IllegalArgumentException => printLine(s"Client socket $client: ${invalid.getMessage}")
      case _: EOFException                   => printLine(s"Unexpected EOF from client socket $client.")
      case e: IOException                    =>
        // One misbehaving client must not take the server down.
        printLine(s"Client socket $client failed: ${e.getMessage}")
    }
  }

  /** Serves on an IP address. */
  def run(address: IpSocketAddress)(using io: Io[IpStreams], async: Async^, support: StreamApp.IoSupport): Unit =
    run(tcp.bind(address, connections = 4))

  /** Serves on a Unix socket path: the same server, bound another way. */
  def run(address: UnixAddress)(using io: Io[UnixStreams], async: Async^, support: StreamApp.IoSupport): Unit =
    run(unix.bind(address, connections = 4))

  private def run(binding: Resource[StreamServer]^)(using Async^, StreamApp.IoSupport): Unit =
    binding.use: server =>
      // Each connection is used by the future that serves it, and closed when it has been served.
      server.accepts.parEvalSink(server.connections)(_.use(client => serve(client))).foreachDrop
}
