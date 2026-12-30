package gears.async.streams

import gears.async.Async
import gears.async.Uses
import gears.async.io.ClosedChannelException

import java.nio.ByteBuffer
import scala.language.experimental.captureChecking

/** A pool of buffers to read into and write from, lent in sets: at most `count` sets, of `each` buffers of `bufferSize`
  * bytes, made by `allocate` when first wanted and then used again and again, so that whoever borrows one allocates
  * nothing of its own. How a buffer is made is the platform's (`StreamApp.IoSupport.buffers`). It may be used from any
  * thread, and calls `allocate` from whichever wants a buffer, perhaps several at once.
  *
  * It is opened in a scope (`Buffers.open`), and used within it alone, as the memory of its buffers may be the scope's.
  * Once the scope has ended nothing is borrowed of it, and a read or write that would be fails, with a
  * `ClosedChannelException`. So does one with a buffer that is held from before, as by a connection that goes on after
  * the server that accepted it: the scope waits, as it ends, for the read or the write that is under way with one, and
  * no other is begun.
  *
  * `count` bounds what its borrowers do at once: one that wants a set while all are out waits for one to be given back.
  * Whoever needs several buffers together has them in one set: gathered one at a time, two could each have some of what
  * is left and wait for ever for the rest.
  */
final class Buffers private (val bufferSize: Int, val count: Int, val each: Int)(allocate: Int => ByteBuffer)(using
    Opening^
) extends Resource:
  require(bufferSize > 0, s"A buffer has room for something: $bufferSize")
  require(count > 0, s"A pool has buffers: $count")
  require(each > 0, s"A set has buffers: $each")

  private[streams] val sets = Lending[Array[ByteBuffer | Null]](count)(Buffers.empty(each))

  /** A set, with all its buffers, cleared: the caller's to give back. The pool is in use while any is made. */
  private def filled()(using Async^): sets.Loan =
    val loan = sets.take()
    if loan == null then throw new ClosedChannelException()
    try
      val set = loan.value
      if !sets.uses.enter() then throw new ClosedChannelException()
      try
        for i <- set.indices do
          val made = set(i)
          // One that cannot be made is made by the next who has the set.
          if made == null then set(i) = allocate(bufferSize) else made.clear(): Unit
      finally sets.uses.leave()
      loan
    catch
      case e: Throwable =>
        loan.giveBack()
        throw e

  /** As `filled`, and in use, until `over`. */
  private[streams] def lending()(using Async^): sets.Loan =
    val loan = filled()
    if !sets.uses.enter() then
      loan.giveBack()
      throw new ClosedChannelException()
    loan

  private[streams] def over(loan: sets.Loan): Unit =
    loan.giveBack()
    sets.uses.leave()

  /** The first buffer of a set, cleared, for as long as `f` takes: what `borrow` gives, for a borrowing as short as one
    * read or one write. Waits while all are out. Fails, with a `ClosedChannelException`, once the pool is closed.
    */
  private[streams] inline def lend[A](inline f: ByteBuffer^ => A)(using Async^): A =
    val loan = lending()
    try f(loan.value(0).nn)
    finally over(loan)

  /** The first buffer of a set, cleared, until the scope ends. Waits while all of them are out. */
  def borrow()(using o: Scope^, a: Async^): ByteBuffer^{o, this} = hold().buffers(0)

  /** A set, until the scope ends, for whoever says when it is using it: see `Held`. Waits while all of them are out. */
  private[async] def hold()(using o: Scope^, a: Async^): Held^{o, this} =
    Resource.open[{this}](new Held(filled(), sets.uses))

  /** Lends no more, ends what is held of it, and is done once none of it is in use: the buffers' memory may be freed
    * then.
    */
  def release()(using Ending^, Async^): Unit = sets.close()

object Buffers:

  private def empty(each: Int): () -> Array[ByteBuffer | Null] = () => new Array[ByteBuffer | Null](each)

  /** A pool of `count` sets, of `each` buffers of `bufferSize` bytes, until the scope ends. What `allocate` is made of
    * the scope is there for as long as the pool is, being opened first: `Buffers.open(8192, 2)(support.buffers())`.
    */
  def open(bufferSize: Int, count: Int, each: Int = 1)(using
      s: Scope^,
      a: Async^
  )(allocate: Int ->{s} ByteBuffer): Buffers^{s} =
    Resource.open(new Buffers(bufferSize, count, each)(allocate))

/** A set of a pool's buffers, until it is ended: by whoever holds it, as their scope ends, or by the pool, as its own
  * scope ends. What is done with the buffers is done in `use`, by any number at once, and none is begun after the end.
  * They are the pool's again once this has ended and nothing is using them, and not before: a read that is under way as
  * its connection's scope ends, begun by one who does not end with it, goes on with a buffer that is nobody else's.
  *
  * Whose turn it is with one of them is for whoever uses it to say, as with a `Semaphore`.
  */
private[async] final class Held private[streams] (loan: Lending[Array[ByteBuffer | Null]]#Loan, pool: Uses)(using
    Opening^
) extends Resource:
  private val set = loan.value
  private val own = Uses()
  own.whenUnused(() => loan.giveBack())

  def buffers(i: Int): ByteBuffer = set(i).nn

  /** All of them, in order. */
  def all: IndexedSeq[ByteBuffer] = set.indices.map(buffers)

  /** Does `body`, which uses the buffers. Fails, with a `ClosedChannelException`, once this has ended. */
  inline def use[A](inline body: A): A =
    enter()
    try body
    finally leave()

  // A use of the set is one of the pool's too, which so waits, as it closes, for no more than what is in use.
  def enter(): Unit =
    if !pool.enter() then throw new ClosedChannelException()
    if !own.enter() then
      pool.leave()
      throw new ClosedChannelException()

  def leave(): Unit =
    own.leave()
    pool.leave()

  /** Ends this, and waits for no one: the buffers are given back by the last who uses them. */
  def release()(using Ending^, Async^): Unit = own.end()
