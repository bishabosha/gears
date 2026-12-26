package gears.async.streams

import gears.async.Async
import gears.async.Future
import gears.async.Semaphore
import gears.async.io.ClosedChannelException
import gears.async.io.Interface
import gears.async.io.Io

import java.nio.ByteBuffer
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.FiniteDuration
import scala.language.experimental.captureChecking
import scala.util.Success

/** A pool of buffers to read into and write from: at most `count` of them, of `bufferSize` bytes each, made by
  * `allocate` when first wanted and then used again and again, so that whoever borrows one allocates nothing of its
  * own. How a buffer is made is the platform's (`StreamApp.IoSupport.buffers`), and so is how long its memory lasts:
  * the pool is not used beyond that. It may be used from any thread, and calls `allocate` from whichever wants a
  * buffer, perhaps several at once.
  *
  * `count` bounds what its borrowers do at once: one that wants a buffer while all are out waits for one to be given
  * back.
  */
final class Buffers(val bufferSize: Int, val count: Int)(allocate: Int => ByteBuffer):
  require(bufferSize > 0, s"A buffer has room for something: $bufferSize")
  require(count > 0, s"A pool has buffers: $count")

  private val shelf = Buffers.Shelf(count)

  /** A buffer for whoever has `permit`, which is given back if there is none to be had, as where there is no memory. */
  private def take(permit: Semaphore.Guard): ByteBuffer =
    try
      val pooled = shelf.poll()
      if pooled != null then pooled else allocate(bufferSize)
    catch
      case e: Throwable =>
        permit.release()
        throw e

  private[streams] def permitted()(using Async^): Semaphore.Guard = shelf.out.acquire()

  /** As `take`, of a buffer the pool's closing waits for. */
  private[streams] def lending(permit: Semaphore.Guard): ByteBuffer =
    shelf.lent()
    try take(permit)
    catch
      case e: Throwable =>
        shelf.lentNoMore()
        throw e

  private[streams] def lendingOver(buffer: ByteBuffer, permit: Semaphore.Guard): Unit =
    shelf.giveBack(buffer, permit)
    shelf.lentNoMore()

  /** One of the buffers, cleared, for as long as `f` takes: what `borrow` gives, for a borrowing as short as one read
    * or one write, with nothing made for it but the buffer the first time. Waits while all of them are out. Fails, with
    * a `ClosedChannelException`, once the pool is closed.
    */
  private[streams] inline def lend[A](inline f: ByteBuffer^ => A)(using Async^): A =
    val permit = permitted()
    val buffer = lending(permit)
    try f(buffer)
    finally lendingOver(buffer, permit)

  /** One of the buffers, cleared, until the scope ends. Waits while all of them are out. */
  def borrow()(using o: Scope^, a: Async^): ByteBuffer^{o, this} =
    val shelf = this.shelf
    val permit = shelf.out.acquire()
    val buffer = take(permit)
    Scope.bracket(buffer)(_ => shelf.giveBack(buffer, permit))

  /** `count` of the buffers, for what is done with them a turn at a time, of `turns`, until the scope ends: see `Held`.
    * Waits while there are not as many.
    */
  private[async] def hold(count: Int = 1, turns: Turns = Turns())(using o: Scope^, a: Async^): Held^{o, this} =
    val held = holding(takeTogether(count), turns)
    shelf.holds(held)
    Scope.bracket(held)(_.end())

  /** Two of the buffers, each for what is done with it a turn at a time, as `hold` gives one: to be taken so by whoever
    * needs both, where two calls of `hold` could each wait for what another who has made one of theirs has.
    */
  private[async] def holdTwo(first: Turns, second: Turns)(using
      o: Scope^,
      a: Async^
  ): (Held^{o, this}, Held^{o, this}) =
    val taken = takeTogether(2)
    val (one, other) = (holding(taken.take(1), first), holding(taken.drop(1), second))
    shelf.holds(one, other)
    (Scope.bracket(one)(_.end()), Scope.bracket(other)(_.end()))

  private def holding(taken: List[(ByteBuffer, Semaphore.Guard)], turns: Turns): Held =
    val shelf = this.shelf
    new Held(
      taken.map(_(0)).toIndexedSeq,
      turns,
      held =>
        taken.foreach(shelf.giveBack(_, _))
        shelf.heldNoMore(held)
    )

  /** Lends no more, has what is held of it be held no more, and returns once nothing is being done with any of either:
    * the buffers' memory may be freed then. Done as the scope of the pool ends (`within`), and before that by whoever
    * has something else to free that is used along with the buffers.
    */
  private[async] def close()(using Async^): Unit = shelf.close()

  /** `count` of the buffers, once there are as many. Those who want several gather them one after another: if they did
    * at once, each could have some of what is left and wait for ever for the rest, which the others have.
    */
  private def takeTogether(count: Int)(using Async^): List[(ByteBuffer, Semaphore.Guard)] =
    require(count <= this.count, s"A pool of ${this.count} buffers never has $count")
    val gathering = if count > 1 then shelf.gathering.acquire() else null
    var taken = List.empty[(ByteBuffer, Semaphore.Guard)]
    try
      for _ <- 1 to count do
        val permit = shelf.out.acquire()
        taken = (take(permit), permit) :: taken
      taken.reverse
    catch
      case e: Throwable =>
        taken.foreach(shelf.giveBack(_, _))
        throw e
    finally if gathering != null then gathering.release()

object Buffers:

  /** A pool that is used within the scope alone, as where the memory of its buffers is the scope's: once it has ended
    * nothing is borrowed of it, and a read or write that would be fails, with a `ClosedChannelException`. So does one
    * with a buffer that is held from before, as by a connection that goes on after the server that accepted it: the
    * scope waits, as it ends, for the read or the write that is under way with one, and no other is begun.
    */
  private[async] def within(bufferSize: Int, count: Int)(using
      s: Scope^,
      a: Async^
  )(allocate: Int ->{s} ByteBuffer): Buffers^{s} =
    val made = new Buffers(bufferSize, count)(allocate)
    val shelf = made.shelf
    Scope.defer(shelf.close())
    made

  /** What a pool has of its buffers, apart from how they are made. */
  private final class Shelf(count: Int):
    private val free = ConcurrentLinkedQueue[ByteBuffer]()
    val out = Semaphore(count) // a permit for each buffer that may be out
    val gathering = Semaphore(1) // whose turn it is to take several

    // Under this one's lock: whether it has been closed, how many are lent for one read or write, and who waits, once
    // it has been closed, for the last of those to be over.
    private var closed = false
    private var lending = 0
    private var held = Set.empty[Held] // until their buffers are given back, which is after the last turn with them
    private var quiet: Future.Promise[Unit] | Null = null

    /** A buffer that was used before, if there is one. */
    def poll(): ByteBuffer | Null =
      if synchronized(closed) then throw new ClosedChannelException()
      free.poll()

    /** Has `buffer`, taken with `permit`, be another's to take. */
    def giveBack(buffer: ByteBuffer, permit: Semaphore.Guard): Unit =
      buffer.clear()
      free.add(buffer)
      permit.release()

    /** Has these be ended when the pool is closed. If it has been, their buffers are given back, and this fails. */
    def holds(these: Held*): Unit =
      val late = synchronized {
        if !closed then held = held ++ these
        closed
      }
      if late then
        these.foreach(_.end())
        throw new ClosedChannelException()

    def heldNoMore(one: Held): Unit = synchronized { held = held - one }

    def lent(): Unit = synchronized { lending += 1 }

    def lentNoMore(): Unit =
      val waiting = synchronized {
        lending -= 1
        if lending == 0 then quiet else null
      }
      if waiting != null then waiting.complete(Success(()))

    /** Gives no more, and returns once what was lent for one read or write is not used any longer, nor what is held:
      * the buffers' memory may be freed then. What is under way with them is to have been stopped, by closing what it
      * reads or writes, or by cancelling whoever does.
      */
    def close()(using Async^): Unit =
      val waited = synchronized {
        closed = true
        if lending > 0 then
          val last = Future.Promise[Unit]()
          quiet = last
          last
        else null
      }
      if waited != null then waited.asFuture.awaitResult: Unit
      synchronized(held).foreach(_.over())

/** Buffers of a pool's, for what is done with them a turn at a time by whoever has the turn: the reads of a connection,
  * say, each into the one buffer. They are the pool's again once this has ended and no turn is being taken, and not
  * before: what is under way with them as their scope ends, begun by one who does not end with it, goes on with buffers
  * that are nobody else's, and they are given back as it ends its turn. They are ended by the pool too, as it is
  * closed, however long whoever holds them means to.
  */
private[async] final class Held private[streams] (
    val buffers: IndexedSeq[ByteBuffer],
    val turns: Turns,
    giveBack: Held -> Unit
):
  @volatile private var ended = false
  private var last: (() -> Unit) | Null = null // under this one's lock

  /** The one, where one is held. */
  def buffer: ByteBuffer = buffers(0)

  /** Fails, with a `ClosedChannelException`, once this has ended. For whoever has the turn: if this does not fail, the
    * buffers are theirs until it is over.
    */
  def check(): Unit = if ended then throw new ClosedChannelException()

  /** Has `stop` done as the pool ends this, before it says that it is closed: for who uses the buffers outside of the
    * turns, to do so no more once `stop` returns. Done at once if the pool has ended it already.
    */
  def stopping(stop: () -> Unit): Unit =
    val now = synchronized {
      if !ended then last = stop
      ended
    }
    if now then stop()

  /** By who holds them: they are given back after the turn that is under way, if there is one. */
  private[streams] def end(): Unit =
    synchronized {
      ended = true
      last = null
    }
    turns.afterwards(() => giveBack(this))

  /** By the pool: once this returns nothing is done with the buffers, nor will be. */
  private[streams] def over()(using Async^): Unit =
    val mine = turns.take()
    try
      val stop = synchronized {
        ended = true
        last
      }
      if stop != null then stop()
    finally turns.done(mine)

/** Turns, taken one after another in the order they are asked for. */
private[async] final class Turns:
  private val turn = Semaphore(1)
  private val left = AtomicReference[(() -> Unit) | Null](null)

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

  def done(mine: Semaphore.Guard): Unit =
    mine.release()
    settle()

  /** Has `last` done once, when no turn is being taken: now, or by whoever ends theirs next with none to follow. */
  def afterwards(last: () -> Unit): Unit =
    left.set(last)
    settle()

  // Whoever ends a turn comes here, and so does what sets what is left to do: the last of them finds the turn free.
  private def settle(): Unit =
    if left.get() != null then
      turn.poll() match
        case Some(mine) =>
          val last = left.getAndSet(null)
          if last != null then last()
          mine.release()
        case None => ()
