package gears.streams.demos

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp
import gears.io.demos.DemoIO.InvalidFrame

import java.io.EOFException
import java.io.IOException

/** `GearsServerSocket`'s echo server with each connection a stream too: its bytes in, through the framing, to its bytes
  * out. Nothing here reads, writes, spawns or closes: the connections are joined, and each is closed when its stream
  * has ended.
  */
object GearsStreamServerSocket {
  private val Response = "Just pinging back!\n"

  /** Replies to the first request with a framed response: whatever the client sent after its frame stays unread. A
    * connection that ends without sending anything is not replied to.
    */
  private def serve(client: Connection)(using support: StreamApp.IoSupport): Stream[Nothing] =
    import support.console.printLine
    // A stream that says something and emits nothing: what a failure's handler goes on with, since printing waits
    // and a handler only chooses the stream to go on with.
    def report(message: String): Stream[Nothing] = Stream.evalSink(printLine(message))
    client.reads
      .through(StreamFrames.decode())
      .take(1)
      .evalMap { request =>
        printLine(s"Client socket $client sent: `$request`")
        Response
      }
      .through(StreamFrames.encode)
      .through(client.writes)
      .handleErrorWith {
        // One misbehaving client must not take the server down; anything else is the server's own failure.
        case invalid: InvalidFrame =>
          report(s"Invalid message size from client socket $client: ${invalid.length}")
        case _: EOFException =>
          report(s"Unexpected EOF from client socket $client.")
        case e: IOException =>
          report(s"Client socket $client failed: ${e.getMessage}")
        case e => throw e
      }

  def run(address: IpSocketAddress)(using io: Io[IpStreams], async: Async, support: StreamApp.IoSupport): Unit =
    Stream
      .resource(tcp.bind(address, connections = 4))
      .flatMap(server => server.accepts.map(serve).parJoin(server.connections))
      .foreachDrop
}
