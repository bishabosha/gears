package gears.async.streams.net

import gears.async.io.Io
import gears.async.io.StreamSockets
import gears.async.streams.Resource
import gears.async.SendableChannel
import gears.async.io.Slot
import gears.async.io.Received
import gears.async.streams.Stream
import gears.async.streams.Pipe
import java.nio.ByteBuffer
import gears.async.Async
import gears.async.Future
import gears.async.SyncChannel
import gears.async.withTimeoutOption
import gears.async.CompletionGroup
import gears.async.streams.Chunk.Bytes
import gears.async.streams.Chunk
import java.io.IOException
import scala.concurrent.TimeoutException
import java.io.Closeable

trait Connection:
  def reads: Stream[Chunk[Byte]]
  def writes: SendableChannel[Chunk[Byte]] & Closeable

  /** Writes a stream's chunks to the connection, in order, and emits nothing: `writes` for a stream. A chunk is taken
    * when the one before it is being written, and what was taken is written before the connection is closed.
    */
  def writePipe: Pipe[Chunk[Byte], Nothing] = _.foreach(chunk => writes.send(chunk))

object Connection:

  /** How long a connection's release waits for what was handed to its writer to be written. */
  private val WriteLinger = scala.concurrent.duration.FiniteDuration(2, "s")

  def resource(using io: Io[StreamSockets])(server: StreamServer, socket: Resource[io.ops.Connection]): Resource[Connection] =
    for
      sock <- socket
      spawn <- Async.streamSpawning
      // Released before `spawn` is: the writer is let finish what it was handed, rather than cancelled under it.
      opened <- Resource.bracket(open(using io, spawn)(server, sock)): opened =>
        opened.writes.close()
        // A peer that takes nothing must not hold the release up: past the linger, the writer is cancelled with `spawn`.
        withTimeoutOption(WriteLinger)(opened.writer.awaitResult)(using io)
    yield opened.connection

  private def open(using io: Io[StreamSockets], spawn: Async.Spawn)(
      server: StreamServer,
      sock: io.ops.Connection
  ): (connection: Connection, writes: SyncChannel[Chunk[Byte]], writer: Future[Unit]) =
      println("Acquiring connection resource for socket: " + sock)
      val slot = Slot[Received]
      val wbuf = ByteBuffer.allocateDirect(8192)
      val write = io.ops.write(sock, wbuf)
      val read = io.ops.read(sock, pool = server.pool, into = slot)
      val rdv = SyncChannel[Chunk[Byte]]()
      val writer = Future {
        // If a write fails, or the writer is cancelled, the channel is closed: a sender then fails rather than waits
        // for ever for a writer that is gone.
        try
          var continue = true
          while continue do
            rdv.read() match
              case Left(_) =>
                continue = false
              case Right(chunk) =>
                val arr = chunk.toArray
                var from = 0
                while from < arr.length do // a chunk of any size, a buffer's worth at a time
                  val n = math.min(arr.length - from, wbuf.capacity())
                  wbuf.clear()
                  wbuf.put(arr, from, n)
                  wbuf.flip()
                  while wbuf.hasRemaining() do io.perform(write) // a write may take only part of what remains
                  from += n
        finally rdv.close()
      }
      val connection = new Connection {
        val writes: SendableChannel[Chunk[Byte]] & Closeable =
          rdv

        val reads: Stream[Chunk[Byte]] =
          Stream.withEmitter[Chunk[Byte]] { ch =>
            println("Starting connection read loop")
            var open = true
            while open do
              io.perform(read)
              val received = slot.clear()
              println("Performed read operation")
              println("Received " + received.buffer.remaining + " bytes")
              if !received.buffer.hasRemaining then // a read that adds nothing is the peer's end: the stream ends
                received.release()
                open = false
              else
                val arr =
                  try
                    val buf = received.buffer
                    val arr = new Array[Byte](buf.remaining)
                    buf.get(arr)
                    Bytes(arr)
                  finally received.release()
                ch.emit(arr)
                println("Sent " + arr.toArray.length + " bytes to downstream")
          }
      }
      (connection, rdv, writer)
