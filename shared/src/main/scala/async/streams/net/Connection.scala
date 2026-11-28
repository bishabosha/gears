package gears.async.streams.net

import gears.async.io.Io
import gears.async.io.StreamSockets
import gears.async.streams.Resource
import gears.async.SendableChannel
import gears.async.io.Slot
import gears.async.io.Received
import gears.async.streams.Stream
import java.nio.ByteBuffer
import gears.async.Async
import gears.async.Future
import gears.async.SyncChannel
import gears.async.CompletionGroup
import gears.async.streams.Chunk.Bytes
import gears.async.streams.Chunk
import java.io.IOException
import scala.concurrent.TimeoutException
import java.io.Closeable

trait Connection:
  def reads: Stream[Bytes]
  def writes: SendableChannel[Bytes] & Closeable

object Connection:

  def resource(using io: Io[StreamSockets])(server: StreamServer, socket: Resource[io.ops.Connection]): Resource[Connection] =
    for
      sock <- socket
      spawn <- Async.streamSpawning
    yield // TODO: direct style acquire?
      println("Acquiring connection resource for socket: " + sock)
      given Async.Spawn = spawn
      val slot = Slot[Received]
      val wbuf = ByteBuffer.allocateDirect(8192)
      val write = io.ops.write(sock, wbuf)
      val read = io.ops.read(sock, pool = server.pool, into = slot)
      val rdv = SyncChannel[Bytes]()
      Future {
        var continue = true
        while continue do
          rdv.read() match
            case Left(_) =>
              continue = false
            case Right(arr) =>
              // TODO: Handle partial writes and errors properly
              wbuf.clear()
              wbuf.put(arr.toArray)
              wbuf.flip()
              io.perform(write)
      }
      new Connection {
        val writes: SendableChannel[Bytes] & Closeable =
          rdv

        val reads: Stream[Bytes] =
          Stream.withEmitter[Bytes] { ch =>
            println("Starting connection read loop")
            while true do
              io.perform(read)
              val received = slot.clear()
              println("Performed read operation")
              println("Received " + received.buffer.remaining + " bytes")
              val arr = try
                val buf = received.buffer
                val arr = new Array[Byte](buf.remaining)
                buf.get(arr)
                Bytes(arr)
              finally
                received.release()
              ch.send(arr)
              println("Sent " + arr.toArray.length + " bytes to downstream")
          }
      }
