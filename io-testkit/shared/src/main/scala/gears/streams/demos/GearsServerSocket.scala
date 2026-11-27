package gears.streams.demos

import gears.async.streams.Stream
import gears.async.streams.net.tcp

import gears.async.Async
import gears.async.Future
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.StreamSockets
import gears.async.io.UnixAddress
import gears.async.io.UnixStreams
import gears.async.io.testkit.BufferArena
import gears.io.testkit.SimpleIO

import java.io.EOFException
import java.io.IOException

import gears.io.demos.{DemoIO, StreamAddress, Sockets}

import DemoIO.{FrameReader, InvalidFrame, StreamProtocol}
import gears.async.io.IpSocketAddress
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection

/** An echo server. The acceptor is a loop, and each connection is its own future whose state machine is now plain
  * sequential code.
  */
object GearsServerSocket {
  private val Response = "Just pinging back!\n"

  /** Reads a length-framed request through one 8 KiB buffer, replies with a framed response, and closes the connection
    * gracefully, so that the client reads the whole reply however the request ended.
    */
  private def serve(client: Connection)(using Async): Unit = {
    ???
    // val arena = BufferArena.open()
    // try {
    //   val buf = arena.allocate(8192)
    //   // One repeatable op per direction for the whole connection; the buffer's limit says how much each read takes.
    //   val read = io.ops.read(client, buf)
    //   val write = io.ops.write(client, buf)

    //   // The request, read exactly to its frame's end: whatever the client sent after it stays unread.
    //   val reader = new FrameReader(buf)
    //   var request: String | Null = null
    //   while request == null do {
    //     val before = buf.position()
    //     io.perform(read)
    //     if buf.position() == before then throw new EOFException("Unexpected EOF") // a read that adds nothing
    //     request = reader.advance()
    //   }
    //   StreamProtocol.frame(Response, buf) // framed, so that the client knows when it has all of it
    //   while buf.hasRemaining() do io.perform(write)
    // } catch {
    //   case invalid: InvalidFrame => println(s"Invalid message size from client socket $client: ${invalid.length}")
    //   case _: EOFException       => println(s"Unexpected EOF from client socket $client.")
    //   case e: IOException        =>
    //     // One misbehaving client must not take the server down.
    //     println(s"Client socket $client failed: ${e.getMessage}")
    // } finally
    //   try SimpleIO.closeGracefully(using io)(client, arena.allocate(256))
    //   finally arena.close()
  }

  def run(address: IpSocketAddress)(using io: Io[IpStreams], async: Async.Spawn, support: StreamApp.IoSupport): Unit = {
    Stream.resource(tcp.bind(address)).map: server =>
      server.accepts.parEvalMap(4)(client => serve(client))
    // val server = Sockets.listen(address)
    // try {
    //   println("Socket is now listening for connections.")
    //   Sockets.serve(server)(client => serve(io, client))
    // } finally io.perform(io.ops.close(server))
  }

  def run(address: StreamAddress)(using io: Io[UnixStreams & IpStreams], async: Async.Spawn, support: StreamApp.IoSupport): Unit = {
    address match
      case addr: IpSocketAddress =>
        run(addr)
      case addr: UnixAddress =>
        sys.error("Unix domain sockets are not supported yet.")
  }
}
