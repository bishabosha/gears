package gears.async.streams

import gears.async.Async
import gears.async.Semaphore
import gears.async.Uses
import gears.async.io.ClosedChannelException
import gears.async.streams.Scope.{Opening, Resource}

import java.nio.ByteBuffer
import java.util.ArrayDeque
import scala.language.experimental.captureChecking
import scala.language.experimental.separationChecking

import caps.unsafe.unsafeAssumePure

/** A pool of buffers to read into and write from, lent in sets: at most `sets` of them, of `perSet` buffers of
  * `bufferSize` bytes, made by `allocate` when first wanted and then used again and again, so that whoever borrows one
  * allocates nothing of its own. How a buffer is made is the platform's (`StreamApp.IoSupport.buffers`). It may be used
  * from any thread, and calls `allocate` from whichever wants a buffer.
  *
  * It is opened in a scope (`Buffers.open`), and used within it alone, as the memory of its buffers may be the scope's.
  * Once the scope has ended nothing is borrowed of it, and a read or write that would be fails, with a
  * `ClosedChannelException`. So does one with a buffer that is held from before, as by a connection that goes on after
  * the server that accepted it: the scope waits, as it ends, for the read or the write that is under way with one, and
  * no other is begun.
  *
  * `sets` bounds what its borrowers do at once: one that wants a set while all are out waits for one to be given back.
  * Whoever needs several buffers together has them in one set: gathered one at a time, two could each have some of what
  * is left and wait for ever for the rest.
  */
private[async] final class Buffers private (val bufferSize: Int, val sets: Int, perSet: Int)(
    allocate: Int => ByteBuffer
)(using
    Opening^
) extends Resource:
  require(bufferSize > 0, s"A buffer has room for something: $bufferSize")
  require(sets > 0, s"A pool has sets of buffers: $sets")
  require(perSet > 0, s"A set has buffers: $perSet")

  // One for each set, and one the pool has itself, until it closes: then whoever waits for a set has that one in turn,
  // finds the pool closed, and passes it on.
  private val permits = Semaphore(sets + 1)
  private val own = permits.poll().get

  private val uses = Uses() // of any set, held or lent, and of `allocate`: none begins once this is closed

  private val free = ArrayDeque[Held.Set]() // under this one's lock, as is `allocate`

  // With a permit, and in a use: a set, its buffers cleared, until it is given back.
  private def take(): Held.Set = synchronized:
    val set = if free.isEmpty then new Held.Set(IndexedSeq.fill(perSet)(allocate(bufferSize))) else free.pop()
    set.clear()
    set

  private def back(set: Held.Set): Unit = synchronized(free.push(set))

  /** A set, its buffers cleared, until the scope ends. Waits while all are out. Fails, with a `ClosedChannelException`,
    * once the pool is closed.
    */
  def hold()(using o: Scope^, a: Async^): Held^{o, this} = Scope.open[{this}]:
    val permit = permits.acquire()
    try
      val set = uses.use(take())(throw new ClosedChannelException())
      // Unchecked: giving a set back uses nothing of the scope's, and may be done after it.
      val ofSet = Uses(unsafeAssumePure { () =>
        back(set)
        permit.release()
      })
      new Held(set, ofSet, uses)
    catch
      case e: Throwable =>
        permit.release()
        throw e

  /** A set, as `hold` gives it, for as long as `f` takes, without a scope: for one read, or one write. Under
    * capture checking `f` keeps none of its buffers.
    */
  private[streams] def lend[A](f: (set: Held.Set^) => A)(using Async^): A =
    permits.withPermit:
      uses.use {
        val set = take()
        try f(set)
        finally back(set)
      }(throw new ClosedChannelException())

  /** Lends no more, tells those who wait for a set, and is done once none is in use, held or lent: the buffers' memory
    * may be freed then.
    */
  def release()(using Ending^, Async^): Unit =
    uses.end()
    own.release()
    uses.close()

private[async] object Buffers:

  /** A pool of `sets` sets, of `perSet` buffers of `bufferSize` bytes, until the scope ends. What `allocate` is made of
    * the scope is there for as long as the pool is, being opened first:
    * `Buffers.open(8192, sets = 2, perSet = 1)(support.buffers())`.
    */
  def open(bufferSize: Int, sets: Int, perSet: Int)(using
      s: Scope^,
      a: Async^
  )(allocate: Int ->{s} ByteBuffer): Buffers^{s} =
    Scope.open(new Buffers(bufferSize, sets, perSet)(allocate))

/** A set of a pool's buffers, until its scope ends, or the pool's does. What is done with the buffers is done in `use`,
  * by any number at once, and none is begun after the end. They are the pool's again once this has ended and nothing is
  * using them, and not before: a read that is under way as its connection's scope ends, begun by one who does not end
  * with it, goes on with a buffer that is nobody else's.
  *
  * Whose turn it is with one of them is for whoever uses it to say, as with a `Semaphore`.
  */
private[async] final class Held private[streams] (set: Held.Set, uses: Uses, ofPool: Uses)(using
    Opening^
) extends Resource:

  /** Does `f`, which uses the buffers, and under capture checking keeps none of them. Fails, with a
    * `ClosedChannelException`, once this has ended: they may be another's then.
    */
  def use[A](f: (set: Held.Set^) => A): A =
    ofPool.use(uses.use(f(set))(throw new ClosedChannelException()))(throw new ClosedChannelException())

  def release()(using Ending^, Async^): Unit = uses.end()

private[async] object Held:

  /** The buffers of a set, each as long as it is one's to use. Made once, with them: the pool has it untracked, and
    * whoever uses it has it as a capability of that use's.
    */
  final class Set private[streams] (buffers: IndexedSeq[ByteBuffer]):
    this: Set^ =>
    def apply(at: Int): ByteBuffer^{this} = buffers(at)
    private[streams] def clear(): Unit = buffers.foreach(_.clear())
