package gears.async.streams

import gears.async.Async
import gears.async.Semaphore
import gears.async.io.ByteStreams
import gears.async.io.Io

import java.io.IOException
import java.nio.ByteBuffer
import scala.concurrent.duration.FiniteDuration

import language.experimental.captureChecking
import caps.unsafe.unsafeAssumePure

/** Something bytes are read from, as they come: a connection, or the read end of a FIFO. */
trait ByteSource:

  /** What came next, however much of it has arrived, or `null` at the end. Waits until there is something. Fails with
    * the `IOException` of a read that failed. Reads made at once from several futures each get a different part of what
    * arrives.
    *
    * This is the read the others are made of: it allocates nothing for a chunk but the chunk.
    */
  def readOrNull()(using Async^): Bytes | Null

  /** Lends what came next to `f`, in a buffer, between its position and its limit, and says whether there was anything:
    * `false` at the end, when `f` is not called. As `readOrNull` otherwise, of which it is the read that copies
    * nothing: where the source reads into a buffer of its own, as a connection does, that buffer is what `f` is lent.
    *
    * The buffer is `f`'s for as long as `f` runs, and no longer: the next read is into it. `f` takes what it wants of
    * it, writes nothing in it, and what it leaves is passed over. Nothing holds `f` to that, which is why this is
    * gears' own, for what is layered on a source within it, as TLS is.
    */
  private[async] def readBuffer(f: ByteBuffer^ => Unit)(using Async^): Boolean =
    val chunk = readOrNull()
    if chunk == null then false
    else
      chunk.lend(f)
      true

  /** `readOrNull`, with `None` for the end. */
  final def read()(using Async^): Option[Bytes] = Option(readOrNull())

  /** What comes, as it arrives, until the end: `readOrNull` as a stream, which fails as a read does. */
  def reads: Stream[Bytes]^{this} = Stream.untilNull(readOrNull())

/** Something bytes are written to, in order: a connection, or the write end of a FIFO. */
trait ByteSink:

  /** Writes all of `bytes`, and returns once they have been taken: a reader that is slow holds the caller here. Fails
    * with the `IOException` of a write that failed. Writes made at once from several futures go out one whole chunk
    * after another, in the order they got their turn.
    *
    * A write that fails, or is cancelled before all of it has gone, leaves the output cut short within its chunk: every
    * write after it fails with an `IOException`, since nothing can follow half a chunk.
    */
  def write(bytes: Bytes)(using Async^): Unit

  /** Writes the bytes of `src` between its position and its limit, all of them, which leaves it at its limit: as
    * `write` otherwise, of which it is the write that copies nothing where the sink writes from buffers, as a
    * connection does, and `src` is one its platform writes from as it is (`StreamApp.IoSupport.buffers`). The buffer is
    * the sink's until this returns. If the write fails or is cancelled, `src` is left where it was, or where the sink
    * knows it got to.
    */
  private[async] def writeBuffer(src: ByteBuffer^)(using Async^): Unit =
    val from = src.position()
    try write(Bytes.fromBuffer(src))
    catch
      case e: Throwable =>
        src.position(from)
        throw e

  /** Writes a stream's chunks, in order, and emits nothing: `write` for a stream, which fails as a write does. The
    * output is not ended when the stream is.
    */
  def writes(upstream: Stream[Bytes]^): Stream[Nothing]^{upstream, this} = upstream.sink(write)

object ByteSource:

  /** A source whose reads can be given a time. */
  private[streams] trait Timed extends ByteSource:

    /** Gives each read from here on `limit` to have something in, or no limit, with `null`: one that has nothing by
      * then fails with a `TimeoutException`, and has read nothing.
      */
    def within(limit: FiniteDuration | Null): Unit

    /** Gives the reads from here on until `nanoTime`, on `System.nanoTime`'s clock, between them: each has what is left
      * until then, and one begun after it, or with nothing by then, fails with a `TimeoutException`. `within` takes it
      * back.
      */
    def until(nanoTime: Long): Unit

  /** What is read from `handle` into the buffer of `held` that is at `at`: one read op, performed by one reader at a
    * time. A read once `held` has ended fails, with a `ClosedChannelException`, unless the end had been read. With
    * `endsOnce` the end, once read, is the end from then on; without, each read asks again, for what may have an end
    * and then more, as a FIFO has between its writers.
    */
  private[streams] def reading(using
      io: Io[ByteStreams]
  )(
      handle: io.ops.Readable^,
      held: Held^,
      at: Int,
      reading: Semaphore, // to read: the op and its buffer are one reader's at a time
      endsOnce: Boolean
  ): Timed^{handle, held} =
    val readOp = held.use(set => io.ops.read(handle, set(at)))
    var atEnd = false // with the turn
    @volatile var limit: FiniteDuration | Null = null
    @volatile var by = 0L // when the reads are to be done by, or 0 where each has its own time, or none
    def readSome()(using Async^): Unit =
      val deadline = by
      if deadline != 0L then
        val left = deadline - System.nanoTime()
        if left <= 0 then throw new java.util.concurrent.TimeoutException("Nothing more was read in the time there was")
        io.perform(readOp, FiniteDuration(left, java.util.concurrent.TimeUnit.NANOSECONDS))
      else
        val within = limit
        if within == null then io.perform(readOp) else io.perform(readOp, within)

    /** Reads once, in a turn of its own: `some`, with what came in `buf`, or `none` at the end. */
    inline def next[A](inline none: A)(inline some: ByteBuffer^ => A)(using Async^): A =
      reading.withPermit:
        if atEnd then none
        else
          held.use: set =>
            val buf = set(at)
            buf.clear()
            readSome()
            buf.flip()
            if buf.hasRemaining then some(buf)
            else // a read that adds nothing is the end
              atEnd = endsOnce
              none

    new Timed:
      def within(limit0: FiniteDuration | Null): Unit =
        limit = limit0
        by = 0L
      def until(nanoTime: Long): Unit = by = if nanoTime == 0L then 1L else nanoTime

      // Copied: the buffer is for the next read.
      def readOrNull()(using Async^): Bytes | Null = next[Bytes | Null](null)(Bytes.fromBuffer(_))

      override private[async] def readBuffer(f: ByteBuffer^ => Unit)(using Async^): Boolean =
        next(false): buf =>
          f(buf)
          true

object ByteSink:

  /** A sink whose writers' turns something else can take too: what ends the output after the write under way. */
  private[streams] trait Timed extends ByteSink:

    /** Does `body` in a turn of its own, after the write that is under way, the first time it is asked and never again.
      */
    def once(body: Async^ ?=> Unit)(using Async^): Unit

    /** Gives each write op from here on `limit` to take something in, or no limit, with `null`: one that has taken
      * nothing by then fails with a `TimeoutException`. Some of what was being written may have gone and some not, so
      * nothing more can be written after.
      */
    def within(limit: FiniteDuration | Null): Unit

    /** What `within` gave it last, or `null`. */
    def limit: FiniteDuration | Null

  /** What is written to `handle` from the buffer of `held` that is at `at`: one write op, performed by one writer at a
    * time, a buffer's worth at a time. A write once `held` has ended fails, with a `ClosedChannelException`.
    */
  private[streams] def writing(using
      io: Io[ByteStreams]
  )(handle: io.ops.Writable^, held: Held^, at: Int): Timed^{handle, held} =
    val writing = Semaphore(1) // to write: the op and its buffer are one writer's at a time
    val writeOp = held.use(set => io.ops.write(handle, set(at)))
    var broken: IOException | Null = null // with the turn: a write did not finish, so nothing can follow it
    var done = false // with the turn
    // The op that writes from a buffer of a caller's, kept for as long as the caller writes from the same one, as one
    // that writes from a buffer of its own does: with the turn.
    var lentFrom: ByteBuffer | Null = null
    var lentOp: (io.ops.Op & gears.async.io.Repeatable) | Null = null
    @volatile var allowed: FiniteDuration | Null = null
    def some(op: io.ops.Op)(using Async^): Unit =
      val limit = allowed
      if limit == null then io.perform(op) else io.perform(op, limit)

    /** Does `body` in a turn of its own, using what is held, where nothing was cut short before it. */
    inline def turn(inline body: Held.Set^ => Unit)(using Async^): Unit =
      writing.withPermit:
        val failed = broken
        if failed != null then throw failed
        held.use(body)

    /** Does `body`, which writes a chunk: if it fails, some of that may have gone and some not. */
    inline def whole(inline body: Unit): Unit =
      try body
      catch
        case e: Throwable =>
          broken = e match
            case io: IOException => io
            case other           => new IOException("An earlier write did not finish", other)
          throw e

    new Timed:
      def within(limit: FiniteDuration | Null): Unit = allowed = limit
      def limit: FiniteDuration | Null = allowed

      def write(bytes: Bytes)(using Async^): Unit =
        turn: set =>
          val buf = set(at)
          whole:
            var rest = bytes
            while rest.nonEmpty do // a chunk of any size, a buffer's worth at a time
              val (now, later) = rest.splitAt(buf.capacity())
              buf.clear()
              now.copyToBuffer(buf)
              buf.flip()
              while buf.hasRemaining() do some(writeOp) // a write may take only part of what remains
              rest = later

      override private[async] def writeBuffer(src: ByteBuffer^)(using Async^): Unit =
        turn: _ =>
          if lentFrom ne src then
            lentOp = io.ops.write(handle, src)
            lentFrom = unsafeAssumePure(src) // kept to tell whether the next write is from the same one
          val op = lentOp.nn
          whole:
            while src.hasRemaining() do some(op)

      def once(body: Async^ ?=> Unit)(using Async^): Unit =
        writing.withPermit:
          if !done then
            done = true
            body
