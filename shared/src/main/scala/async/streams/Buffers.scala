package gears.async.streams

import gears.async.Async
import gears.async.Future
import gears.async.Semaphore
import gears.async.io.ClosedChannelException
import gears.async.io.Interface
import gears.async.io.Io

import java.nio.ByteBuffer
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.duration.FiniteDuration
import scala.language.experimental.captureChecking
import scala.util.Success

/** A pool of buffers to read into and write from, lent in sets: at most `count` sets, of `each` buffers of `bufferSize`
  * bytes, made by `allocate` when first wanted and then used again and again, so that whoever borrows one allocates
  * nothing of its own. How a buffer is made is the platform's (`StreamApp.IoSupport.buffers`), and so is how long its
  * memory lasts: the pool is not used beyond that. It may be used from any thread, and calls `allocate` from whichever
  * wants a buffer, perhaps several at once.
  *
  * `count` bounds what its borrowers do at once: one that wants a set while all are out waits for one to be given back.
  * Whoever needs several buffers together has them in one set: gathered one at a time, two could each have some of what
  * is left and wait for ever for the rest.
  */
final class Buffers(val bufferSize: Int, val count: Int, val each: Int = 1)(allocate: Int => ByteBuffer):
  require(bufferSize > 0, s"A buffer has room for something: $bufferSize")
  require(count > 0, s"A pool has buffers: $count")
  require(each > 0, s"A set has buffers: $each")

  private val shelf = Buffers.Shelf(count, each)

  /** A set, in use: by whoever calls this, who is to `leave` it. */
  private[streams] def take()(using Async^): Held =
    val held = shelf.take()
    try
      // Counted as out by now, so that the pool's closing waits for what is being made.
      held.fill(allocate(bufferSize))
      held
    catch
      case e: Throwable =>
        held.end()
        held.leave()
        throw e

  /** The first buffer of a set, cleared, for as long as `f` takes: what `borrow` gives, for a borrowing as short as one
    * read or one write. Waits while all are out. Fails, with a `ClosedChannelException`, once the pool is closed.
    */
  private[streams] inline def lend[A](inline f: ByteBuffer^ => A)(using Async^): A =
    val held = take()
    try f(held.buffers(0))
    finally
      held.end()
      held.leave()

  /** The first buffer of a set, cleared, until the scope ends. Waits while all of them are out. */
  def borrow()(using o: Scope^, a: Async^): ByteBuffer^{o, this} = hold().buffers(0)

  /** A set, until the scope ends, for whoever says when it is using it: see `Held`. Waits while all of them are out. */
  private[async] def hold()(using o: Scope^, a: Async^): Held^{o, this} =
    val held = Scope.bracket(take())(_.end())
    held.leave()
    held

  /** Lends no more, ends what is held of it, and returns once none of it is in use: the buffers' memory may be freed
    * then. Done as the scope of the pool ends (`within`), and before that by whoever has something else to free that is
    * used along with the buffers.
    */
  private[async] def close()(using Async^): Unit = shelf.close()

object Buffers:

  /** A pool that is used within the scope alone, as where the memory of its buffers is the scope's: once it has ended
    * nothing is borrowed of it, and a read or write that would be fails, with a `ClosedChannelException`. So does one
    * with a buffer that is held from before, as by a connection that goes on after the server that accepted it: the
    * scope waits, as it ends, for the read or the write that is under way with one, and no other is begun.
    */
  private[async] def within(bufferSize: Int, count: Int, each: Int = 1)(using
      s: Scope^,
      a: Async^
  )(allocate: Int ->{s} ByteBuffer): Buffers^{s} =
    val made = new Buffers(bufferSize, count, each)(allocate)
    val shelf = made.shelf
    Scope.defer(shelf.close())
    made

  /** What a pool has of its buffers, apart from how they are made. */
  private[streams] final class Shelf(count: Int, each: Int):
    private val free = ConcurrentLinkedQueue[Array[ByteBuffer | Null]]()
    private val permits = Semaphore(count) // one for each set that may be out

    // Under this one's lock.
    private var out = Set.empty[Held]
    private var closed: Future.Promise[Unit] | Null = null // once it is: complete when nothing is out

    def take()(using Async^): Held =
      val permit = permits.acquire()
      val held = synchronized {
        if closed != null then null
        else
          val pooled = free.poll()
          val held = new Held(this, if pooled != null then pooled else new Array(each), permit)
          out += held
          held
      }
      if held == null then
        permit.release() // for the next that waits, to fail as this does
        throw new ClosedChannelException()
      held

    def giveBack(held: Held): Unit =
      held.clear()
      val waiting = synchronized {
        free.add(held.made)
        out -= held
        if out.isEmpty then closed else null
      }
      held.permit.release()
      if waiting != null then waiting.complete(Success(()))

    def close()(using Async^): Unit =
      val none = Future.Promise[Unit]()
      val (ending, last) = synchronized {
        val before = closed
        val last = if before != null then before else none
        closed = last
        (out, last)
      }
      if ending.nonEmpty then
        ending.foreach(_.end())
        last.asFuture.awaitResult: Unit

/** A set of a pool's buffers, until it is ended: by whoever holds it, as their scope ends, or by the pool, as it is
  * closed. What is done with the buffers is done in `use`, by any number at once, and none is begun after the end. They
  * are the pool's again once this has ended and nothing is using them, and not before: a read that is under way as its
  * connection's scope ends, begun by one who does not end with it, goes on with a buffer that is nobody else's.
  *
  * Whose turn it is with one of them is for whoever uses it to say: see `Turns`.
  */
private[async] final class Held private[streams] (
    shelf: Buffers.Shelf,
    private[streams] val made: Array[ByteBuffer | Null],
    private[streams] val permit: Semaphore.Guard
):
  // Under this one's lock. Whoever takes it is using it, until it has been filled.
  private var uses = 1
  private var ended = false

  def buffers(i: Int): ByteBuffer = made(i).nn

  /** All of them, in order. */
  def all: IndexedSeq[ByteBuffer] = made.indices.map(buffers)

  /** Does `body`, which uses the buffers. Fails, with a `ClosedChannelException`, once this has ended. */
  inline def use[A](inline body: A): A =
    enter()
    try body
    finally leave()

  def enter(): Unit = synchronized {
    if ended then throw new ClosedChannelException()
    uses += 1
  }

  def leave(): Unit =
    val last = synchronized {
      uses -= 1
      ended && uses == 0
    }
    if last then shelf.giveBack(this)

  private[streams] def end(): Unit =
    val last = synchronized {
      val first = !ended
      ended = true
      first && uses == 0
    }
    if last then shelf.giveBack(this)

  /** Makes those there are not yet: one that could not be made is made by the next who has the set. */
  private[streams] inline def fill(inline make: ByteBuffer): Unit =
    for i <- made.indices do if made(i) == null then made(i) = make

  private[streams] def clear(): Unit =
    made.foreach(buffer => if buffer != null then buffer.clear(): Unit)

/** Turns, taken one after another in the order they are asked for. */
private[async] final class Turns:
  private val turn = Semaphore(1)

  /** Does `body` in a turn of its own. */
  inline def taking[A](inline body: A)(using Async^): A =
    val mine = take()
    try body
    finally done(mine)

  def take()(using Async^): Semaphore.Guard = turn.acquire()

  /** A turn if there is one within `limit`, to be ended with `done`: else `null`. */
  def takeWithin(limit: FiniteDuration)(using io: Io[Interface])(using Async^): Semaphore.Guard | Null =
    turn.poll() match
      case Some(mine) => mine
      case None       =>
        Async.group:
          val late = Future(io.perform(io.ops.timer(limit)))
          try
            Async.either(turn, late).awaitResult match
              case Left(mine) => mine
              case Right(_)   => null
          finally late.cancel()

  def done(mine: Semaphore.Guard): Unit = mine.release()
