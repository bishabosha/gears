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

trait Connection:
  def reads: Stream[IArray[Byte]]
  def writes: SendableChannel[IArray[Byte]]

object Connection:
  def resource(using io: Io[StreamSockets])(server: StreamServer, socket: Resource[io.ops.Connection]): Resource[Connection] =
    for
      sock <- socket
      spawn <- Async.streamSpawning
    yield // TODO: direct style acquire?
      given Async.Spawn = spawn
        val slot = Slot[Received]
        val wbuf = ByteBuffer.allocateDirect(8192)
        val write = io.ops.write(sock, wbuf)
        val read = io.ops.read(sock, pool = server.pool, into = slot)
        val rdv = SyncChannel[IArray[Byte]]()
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
          val writes: SendableChannel[IArray[Byte]] =
            rdv

          val reads: Stream[IArray[Byte]] =
            Stream.withEmitter[IArray[Byte]] { ch =>
              while true do
                io.perform(read)
                val received = slot.clear()
                val arr = try
                  val buf = received.buffer
                  val arr = new Array[Byte](buf.remaining)
                  buf.get(arr)
                  IArray.unsafeFromArray(arr)
                finally
                  received.release()
                ch.send(arr)
            }
        }
