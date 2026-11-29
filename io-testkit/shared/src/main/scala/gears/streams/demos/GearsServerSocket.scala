package gears.streams.demos

import gears.async.Async
import gears.async.Future
import gears.async.GearsCancellationException
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.StreamSockets
import gears.async.io.UnixAddress
import gears.async.io.UnixStreams
import gears.async.io.testkit.BufferArena
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp
import gears.io.demos.{DemoIO, Sockets, StreamAddress}
import gears.io.testkit.SimpleIO

import java.io.EOFException
import java.io.IOException
import java.nio.ByteBuffer

import DemoIO.{FrameParser, StreamProtocol}

/** An echo server. The acceptor is a loop, and each connection is its own future whose state machine is now plain
  * sequential code.
  */
object GearsServerSocket {
  private val Response = "Just pinging back!\n"

  /** Reads a length-framed request through one 8 KiB buffer, replies with a framed response, and closes the connection
    * gracefully, so that the client reads the whole reply however the request ended.
    */
  private def serve(client: Connection)(using Async): Unit = {

    println("APP, handling new client connection")
    val arena = BufferArena.open()
    try {
      val buf = arena.allocate(8192)
      // One repeatable op per direction for the whole connection; the buffer's limit says how much each read takes.

      // The request, read exactly to its frame's end: whatever the client sent after it stays unread.
      // A read hands over a chunk of whatever size arrived, so the frame is reassembled from them: `FrameReader`
      // is for reads made into its own buffer, whose limit it sets to exactly what it wants next.
      val parser = new FrameParser
      var request: String | Null = null
      while request == null do {
        println("APP, about to read")
        client.read() match
          case None =>
            println("APP, read returned the end")
            throw new EOFException("Unexpected EOF") // the peer ended before the frame did
          case Some(value) =>
            println("APP, read " + value.toArray.length + " bytes")
            parser.feed(ByteBuffer.wrap(value.toArray))
            request = parser.next()
      }
      StreamProtocol.frame(Response, buf) // framed, so that the client knows when it has all of it
      client.write(ByteChunk.fromBuffer(buf)) // returns once it is written, or fails as the write did
    } catch {
      case invalid: IllegalArgumentException => println(s"Client socket $client: ${invalid.getMessage}")
      case _: EOFException                   => println(s"Unexpected EOF from client socket $client.")
      case e: IOException                    =>
        // One misbehaving client must not take the server down.
        println(s"Client socket $client failed: ${e.getMessage}")
    } finally arena.close()
  }

  def run(address: IpSocketAddress)(using io: Io[IpStreams], async: Async, support: StreamApp.IoSupport): Unit = {
    Stream
      .resource(tcp.bind(address, connections = 4))
      .flatMap: server =>
        server.accepts.parEvalSink(server.connections)(serve) // each closed when it has been served
      .foreachDrop
  }

  def run(
      address: StreamAddress
  )(using io: Io[UnixStreams & IpStreams], async: Async, support: StreamApp.IoSupport): Unit = {
    address match
      case addr: IpSocketAddress =>
        run(addr)
      case addr: UnixAddress =>
        sys.error("Unix domain sockets are not supported yet.")
  }
}
