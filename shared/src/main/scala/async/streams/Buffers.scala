package gears.async.streams

import gears.async.Async
import gears.async.Semaphore
import gears.async.Uses
import gears.async.io.ClosedChannelException
import gears.async.streams.Scope.{Opening, Resource}

import java.nio.ByteBuffer
import java.util.ArrayDeque
import java.util.ArrayList
import java.util.IdentityHashMap
import scala.language.experimental.captureChecking
import scala.language.experimental.separationChecking

import caps.unsafe.{unsafeAssumePure, untrackedCaptures}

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

  private val permits = Semaphore(sets)

  private val lending = Uses() // what is lent for one call, all of it together

  // Under this one's lock, as is `allocate`, which so is not called once this is closed.
  private val free = ArrayDeque[Held.Set]()
  private val out = IdentityHashMap[Held.Set, Uses]() // what is held, each until its own scope ends
  @untrackedCaptures private var closed = false

  // With a permit: a set, its buffers cleared, until it is given back.
  private def take(): Held.Set = synchronized:
    if closed then throw new ClosedChannelException()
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
      synchronized:
        val set = take()
        // Unchecked: giving a set back uses nothing of the scope's, and may be done after it.
        val uses = Uses(unsafeAssumePure { () =>
          synchronized:
            out.remove(set)
            back(set)
          permit.release()
        })
        out.put(set, uses)
        new Held(set, uses)
    catch
      case e: Throwable =>
        permit.release()
        throw e

  /** A set, as `hold` gives it, for as long as `f` takes, without a scope: for one read, or one write. Under
    * capture checking `f` keeps none of its buffers.
    */
  private[streams] def lend[A](f: (set: Held.Set^) => A)(using Async^): A =
    permits.withPermit:
      lending.use {
        val set = take()
        try f(set)
        finally back(set)
      }(throw new ClosedChannelException())

  /** Lends no more, ends what is out, and is done once none of it is in use: the buffers' memory may be freed then. */
  def release()(using Ending^, Async^): Unit =
    val all = synchronized:
      closed = true
      ArrayList(out.values)
    all.add(lending)
    all.forEach(_.end())
    all.forEach(_.close())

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

/** A set of a pool's buffers, until it is ended: by whoever has it, or by the pool, as its own scope ends. What is done
  * with the buffers is done in `use`, by any number at once, and none is begun after the end. They are the pool's again
  * once this has ended and nothing is using them, and not before: a read that is under way as its connection's scope
  * ends, begun by one who does not end with it, goes on with a buffer that is nobody else's.
  *
  * Whose turn it is with one of them is for whoever uses it to say, as with a `Semaphore`.
  */
private[async] final class Held private[streams] (set: Held.Set, private[async] val uses: Uses)(using
    Opening^
) extends Resource:

  /** Does `f`, which uses the buffers, and under capture checking keeps none of them. Fails, with a
    * `ClosedChannelException`, once this has ended: they may be another's then.
    */
  def use[A](f: (set: Held.Set^) => A): A = uses.use(f(set))(throw new ClosedChannelException())

  def release()(using Ending^, Async^): Unit = uses.end()

private[async] object Held:

  /** The buffers of a set, each as long as it is one's to use. Made once, with them: the pool has it untracked, and
    * whoever uses it has it as a capability of that use's.
    */
  final class Set private[streams] (buffers: IndexedSeq[ByteBuffer]):
    this: Set^ =>
    def apply(at: Int): ByteBuffer^{this} = buffers(at)
    private[streams] def clear(): Unit = buffers.foreach(_.clear())
