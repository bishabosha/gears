package gears.async.streams.net

import gears.async.Async
import gears.async.Semaphore
import gears.async.io.Io
import gears.async.io.StreamSockets
import gears.async.streams.Buffers
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Pipe
import gears.async.streams.Resource
import gears.async.streams.Stream

import java.io.IOException
import java.nio.ByteBuffer
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.TimeoutException

trait Connection:

  /** What the peer sent next, however much of it has arrived, or `null` at its end, and from then on. Waits until there
    * is something. Fails with the `IOException` of a read that failed. Reads made at once from several futures each get
    * a different part of what arrives.
    *
    * This is the read the others are made of: it allocates nothing for a chunk but the chunk.
    */
  def readOrNull()(using Async): Chunk[Byte] | Null

  /** `readOrNull`, with `None` for the peer's end. */
  final def read()(using Async): Option[Chunk[Byte]] = Option(readOrNull())

  /** What the peer sends, as it arrives, until its end: `readOrNull` as a stream, which fails as a read does. */
  def reads: Stream[Chunk[Byte]] = Stream.untilNull(readOrNull())

  /** Writes all of `bytes`, and returns once the connection has taken them: a peer that is slow to read holds the
    * caller here. Fails with the `IOException` of a write that failed, and after `endOfOutput`.
    *
    * Writes made at once from several futures go out one whole chunk after another, in the order they were made, and
    * those that wait while another is being written go out together, in as few writes as they fit in: many small chunks
    * cost one write, not one each. A write that fails, or is cancelled before all of it has gone, leaves the output cut
    * short, perhaps within another's chunk: every write after it fails with an `IOException`.
    */
  def write(bytes: Chunk[Byte])(using Async): Unit

  /** Ends the output: the peer reads what was written and then the end of the stream, while `reads` goes on. Done once,
    * however often it is asked for; the connection's close does it for one that did not.
    */
  def endOfOutput()(using Async): Unit

  /** Writes a stream's chunks to the connection, in order, and emits nothing: `write` for a stream, which fails as a
    * write does. The output is not ended when the stream is.
    */
  def writes: Pipe[Chunk[Byte], Nothing] = _.evalSink(write)

object Connection:

  /** A write that is waiting for its turn, or being written. */
  private final class Pending(val bytes: Chunk[Byte]):
    private val claimed = AtomicBoolean(false) // by whoever writes it, or by its caller giving it up
    @volatile var done = false // all of it has gone

    /** Whether it is the caller's to write: not if it was given up while it waited. */
    def take(): Boolean = claimed.compareAndSet(false, true)

    /** Gives it up, unless its writing has begun. */
    def withdraw(): Unit = { claimed.compareAndSet(false, true); () }

  /** A connection over `socket`, which is acquired with it and released with it, reading into and writing from two of
    * `buffers`, held for as long as it is open.
    */
  def resource(using
      io: Io[StreamSockets]
  )(buffers: Buffers, socket: Resource[io.ops.Connection]): Resource[Connection] =
    Resource:
      // The socket first, so that it is closed whatever becomes of the rest, and after the buffers are given back.
      val sock = socket.acquire()
      // Two buffers for as long as the connection is open, one for each direction: an op is of one buffer, and each
      // direction has one op.
      val rbuf = buffers.borrowed.acquire()
      val wbuf = buffers.borrowed.acquire()
      val readOp = io.ops.read(sock, rbuf)
      val writeOp = io.ops.write(sock, wbuf)
      // The read op and its buffer are one reader's at a time, as the write op and its buffer are one writer's.
      val reading = Semaphore(1)
      var atEnd = false // under `reading`
      // The write op and its buffer are one writer's at a time: whoever holds the turn. A write is queued before its
      // turn is waited for, and whoever has the turn writes what is queued along with its own, a buffer's worth at a
      // time: writes that waited on one go out together.
      val writing = Semaphore(1)
      val queued = ConcurrentLinkedQueue[Pending]()
      val filled = ArrayBuffer[Pending]() // under `writing`: the writes that end in the buffer being written
      var head: Pending | Null = null // under `writing`: the write cut by the buffer's end, if one was
      var rest: Chunk[Byte] = Chunk.empty // under `writing`: what of `head` is still to go
      var broken: IOException | Null = null // under `writing`: a write did not finish, so the bytes after it cannot go
      var ended = false // under `writing`

      // Writes one buffer of what is queued, in the order it was queued: as many writes as fit, and of the last as
      // much as fits. Under `writing`.
      def writeQueued()(using Async): Unit =
        try
          wbuf.clear()
          filled.clear()
          var room = true
          while room do
            if head == null then
              var next = queued.poll()
              while next != null && !next.take() do next = queued.poll() // not those given up while they waited
              if next != null then
                head = next
                rest = next.bytes
            val current = head
            if current == null then room = false
            else
              val (now, later) = rest.splitAt(wbuf.remaining())
              ByteChunk.copyToBuffer(now, wbuf)
              rest = later
              if later.isEmpty then
                filled += current
                head = null
              else room = false // the buffer is full
          wbuf.flip()
          while wbuf.hasRemaining() do io.perform(writeOp) // a write may take only part of what remains
          filled.foreach(_.done = true)
        catch
          case e: Throwable =>
            // Some of what was queued may have gone and some not, and not only the caller's: nothing can follow it.
            broken = e match
              case io: IOException => io
              case other           => new IOException("An earlier write to the connection did not finish", other)
            throw e

      new Connection {
        def write(bytes: Chunk[Byte])(using Async): Unit =
          val mine = Pending(bytes)
          queued.add(mine)
          val turn =
            try writing.acquire()
            catch
              case e: Throwable =>
                mine.withdraw() // not written by whoever has the turn, unless it has begun to
                throw e
          try
            // Whoever had the turn may have written it already.
            while !mine.done do
              val failed = broken
              if failed != null then throw failed
              writeQueued()
          finally turn.release()

        def endOfOutput()(using Async): Unit =
          val turn = writing.acquire() // after a write that is under way
          try
            if !ended then
              while head != null && broken == null do writeQueued() // the whole of a write that has begun
              ended = true
              io.perform(io.ops.shutdownOutput(sock))
          finally turn.release()

        def readOrNull()(using Async): Chunk[Byte] | Null =
          val turn = reading.acquire()
          try
            if atEnd then null
            else
              rbuf.clear()
              io.perform(readOp)
              rbuf.flip()
              if rbuf.hasRemaining then ByteChunk.fromBuffer(rbuf) // copied: the buffer is for the next read
              else // a read that adds nothing is the peer's end
                atEnd = true
                null
          finally turn.release()
      }

  /** `handle`, a socket that is open already, as a resource: closed gracefully when it is released. */
  private[net] def closing(using io: Io[StreamSockets])(handle: io.ops.Connection): Resource[io.ops.Connection] =
    Resource.of(handle)(closeGracefully(_))

  /** How long a graceful close waits for the peer's end, by default. */
  private val Linger: scala.concurrent.duration.FiniteDuration = scala.concurrent.duration.FiniteDuration(2, "s")

  private def shutdownOutput(using io: Io[StreamSockets])(handle: io.ops.Connection)(using Async): Unit =
    io.perform(io.ops.shutdownOutput(handle))

  private[net] def closeGracefully(using
      io: Io[StreamSockets]
  )(handle: io.ops.Connection, timeout: scala.concurrent.duration.FiniteDuration = Linger)(using
      Async
  ): Unit =
    try {
      // The connection's own `endOfOutput` may have done this already, which some backends report as a failure: the
      // peer's end is waited for all the same.
      try shutdownOutput(handle)
      catch case _: IOException => ()
        // What the peer still sends is read and dropped. Allocated only now, and on the heap: most peers have ended.
      val scratch = ByteBuffer.allocate(1024)
      val read = io.ops.read(handle, scratch)
      val deadline = System.nanoTime() + timeout.toNanos
      var open = true
      while open do {
        val left = deadline - System.nanoTime()
        if left <= 0 then open = false
        else {
          scratch.clear()
          io.perform(read, scala.concurrent.duration.FiniteDuration(left, java.util.concurrent.TimeUnit.NANOSECONDS))
          open = scratch.position() > 0 // a read that adds nothing is the peer's end
        }
      }
    } catch {
      case _: IOException | _: TimeoutException => () // reset, or never ended: closed on all the same
    } finally io.perform(io.ops.close(handle))
