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
import gears.async.GearsCancellationException
import gears.async.streams.Chunk.Bytes

/** An echo server. The acceptor is a loop, and each connection is its own future whose state machine is now plain
  * sequential code.
  */
object GearsServerSocket {
  private val Response = "Just pinging back!\n"

  /** Reads a length-framed request through one 8 KiB buffer, replies with a framed response, and closes the connection
    * gracefully, so that the client reads the whole reply however the request ended.
    */
  private def serve(client: Connection)(using Async): Unit = Async.group {

    println("APP, handling new client connection")
    val arena = BufferArena.open()
    try {
      val buf = arena.allocate(8192)
      val readCh = client.reads.runToChannel
      // One repeatable op per direction for the whole connection; the buffer's limit says how much each read takes.

      // The request, read exactly to its frame's end: whatever the client sent after it stays unread.
      val reader = new FrameReader(buf)
      var request: String | Null = null
      while request == null do {
        val before = buf.position()
        println("APP, about to read from channel")
        readCh.read() match
          case Left(_) =>
            println("APP, read returned Left")
            throw IOException("Unexpected read result") // real life, send an error response to the client
          case Right(value) =>
            buf.put(value.toArray) // todo: manage buffer overflow
            buf.flip() // prepare the buffer for reading by the FrameReader
            println("APP, read " + (buf.position() - before) + " bytes into buffer")

        if buf.position() == before then throw new EOFException("Unexpected EOF") // a read that adds nothing
        request = reader.advance()
      }
      StreamProtocol.frame(Response, buf) // framed, so that the client knows when it has all of it
      while buf.hasRemaining() do
        val arr = new Array[Byte](buf.remaining())
        buf.get(arr)
        client.writes.send(Bytes(arr))
      client.writes.close()
    } catch {
      case invalid: InvalidFrame => println(s"Invalid message size from client socket $client: ${invalid.length}")
      case _: EOFException       => println(s"Unexpected EOF from client socket $client.")
      case e: IOException        =>
        // One misbehaving client must not take the server down.
        println(s"Client socket $client failed: ${e.getMessage}")
    } finally
      arena.close()
  }

  def run(address: IpSocketAddress)(using io: Io[IpStreams], async: Async, support: StreamApp.IoSupport): Unit = {
    Stream.resource(tcp.bind(address))
      .flatMap: server =>
        server.accepts.parEvalMap(4)(client => serve(client))
      .runDrain
  }

  def run(address: StreamAddress)(using io: Io[UnixStreams & IpStreams], async: Async, support: StreamApp.IoSupport): Unit = {
    address match
      case addr: IpSocketAddress =>
        run(addr)
      case addr: UnixAddress =>
        sys.error("Unix domain sockets are not supported yet.")
  }
}
