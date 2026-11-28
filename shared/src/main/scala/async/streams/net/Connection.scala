package gears.async.streams.net

import gears.async.Async
import gears.async.Semaphore
import gears.async.io.Io
import gears.async.io.Received
import gears.async.io.Slot
import gears.async.io.StreamSockets
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Pipe
import gears.async.streams.Resource
import gears.async.streams.Stream

import java.nio.ByteBuffer

trait Connection:

  /** What the peer sent next, however much of it has arrived, or `null` at its end, and from then on. Waits until there
    * is something. Fails with the `IOException` of a read that failed. Reads made at once from several futures each
    * get a different part of what arrives.
    *
    * This is the read the others are made of: it allocates nothing for a chunk but the chunk.
    */
  def readOrNull()(using Async): Chunk[Byte] | Null

  /** `readOrNull`, with `None` for the peer's end. */
  final def read()(using Async): Option[Chunk[Byte]] = Option(readOrNull())

  /** What the peer sends, as it arrives, until its end: `readOrNull` as a stream, which fails as a read does. */
  def reads: Stream[Chunk[Byte]] = Stream.untilNull(readOrNull())

  /** Writes all of `bytes`, and returns once the connection has taken them: a peer that is slow to read holds the
    * caller here. Fails with the `IOException` of a write that failed, and after `endOfOutput`. Writes made at once
    * from several futures go out one whole chunk after another, in the order they got their turn.
    */
  def write(bytes: Chunk[Byte])(using Async): Unit

  /** Ends the output: the peer reads what was written and then the end of the stream, while `reads` goes on. Done
    * once, however often it is asked for; the connection's close does it for one that did not.
    */
  def endOfOutput()(using Async): Unit

  /** Writes a stream's chunks to the connection, in order, and emits nothing: `write` for a stream, which fails as a
    * write does. The output is not ended when the stream is.
    */
  def writes: Pipe[Chunk[Byte], Nothing] = _.foreach(write)

object Connection:

  def resource(using
      io: Io[StreamSockets]
  )(server: StreamServer, socket: Resource[io.ops.Connection]): Resource[Connection] =
    socket.map(sock => open(server, sock))

  private def open(using io: Io[StreamSockets])(server: StreamServer, sock: io.ops.Connection): Connection =
      println("Acquiring connection resource for socket: " + sock)
      val slot = Slot[Received]
      val wbuf = ByteBuffer.allocateDirect(8192)
      val writeOp = io.ops.write(sock, wbuf)
      val readOp = io.ops.read(sock, pool = server.pool, into = slot)
      // The read op and its slot are one reader's at a time, as the write op and its buffer are one writer's.
      val reading = Semaphore(1)
      var atEnd = false // under `reading`
      // The write op and its buffer are one writer's at a time: whoever holds the turn.
      val writing = Semaphore(1)
      var ended = false // under `writing`
      new Connection {
        def write(bytes: Chunk[Byte])(using Async): Unit =
          val turn = writing.acquire()
          try
            var rest = bytes
            while rest.nonEmpty do // a chunk of any size, a buffer's worth at a time
              val (now, later) = rest.splitAt(wbuf.capacity())
              wbuf.clear()
              ByteChunk.copyToBuffer(now, wbuf)
              wbuf.flip()
              while wbuf.hasRemaining() do io.perform(writeOp) // a write may take only part of what remains
              rest = later
          finally turn.release()

        def endOfOutput()(using Async): Unit =
          val turn = writing.acquire() // after a write that is under way
          try
            if !ended then
              ended = true
              io.perform(io.ops.shutdownOutput(sock))
          finally turn.release()

        def readOrNull()(using Async): Chunk[Byte] | Null =
          val turn = reading.acquire()
          try
            if atEnd then null
            else
              io.perform(readOp)
              val received = slot.clear()
              try
                if received.buffer.hasRemaining then ByteChunk.fromBuffer(received.buffer) // copied
                else // a read that adds nothing is the peer's end
                  atEnd = true
                  null
              finally received.release() // the buffer goes back to its pool
          finally turn.release()
      }
