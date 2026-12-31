package gears.async.streams

import gears.async.Async
import gears.async.Semaphore

import java.nio.ByteBuffer
import java.util.ArrayDeque
import scala.language.experimental.captureChecking
import scala.language.experimental.separationChecking

/** A pool of buffers to read into and write from, lent in sets: at most `sets` of them, of `perSet` buffers of
  * `bufferSize` bytes, made by `allocate` when first wanted and then used again and again, so that whoever borrows one
  * allocates nothing of its own. How a buffer is made is the platform's (`StreamApp.IoSupport.buffers`). It may be used
  * from any thread, and calls `allocate` from whichever wants a buffer.
  *
  * It is used within the scope that `allocate` is of, as the memory of its buffers may be the scope's.
  *
  * `sets` bounds what its borrowers do at once: one that wants a set while all are out waits for one to be given back.
  * Whoever needs several buffers together has them in one set: gathered one at a time, two could each have some of what
  * is left and wait for ever for the rest.
  */
private[async] final class Buffers private (val bufferSize: Int, val sets: Int, perSet: Int)(
    allocate: Int => ByteBuffer
):
  require(bufferSize > 0, s"A buffer has room for something: $bufferSize")
  require(sets > 0, s"A pool has sets of buffers: $sets")
  require(perSet > 0, s"A set has buffers: $perSet")

  private val permits = Semaphore(sets)
  private val free = ArrayDeque[Buffers.Set]() // under its own lock, as is `allocate`

  // With a permit: a set, its buffers cleared, until it is given back.
  private def take(): Buffers.Set = free.synchronized:
    val set = if free.isEmpty then new Buffers.Set(IndexedSeq.fill(perSet)(allocate(bufferSize))) else free.pop()
    set.clear()
    set

  /** A set, its buffers cleared, until the scope ends. Waits while all are out. */
  def hold()(using s: Scope^, a: Async^): Buffers.Set^{s, this} = Scope.extend[{this}]:
    val free = this.free
    Scope.bracket(permits.acquire())(_.release()): Unit
    val set = take()
    Scope.defer(free.synchronized(free.push(set)))
    set

  /** A set, as `hold` gives it, for as long as `f` takes, without a scope: for one read, or one write. Under
    * capture checking `f` keeps none of its buffers.
    */
  private[streams] def lend[A](f: (set: Buffers.Set^) => A)(using Async^): A =
    permits.withPermit:
      val set = take()
      try f(set)
      finally free.synchronized(free.push(set))

private[async] object Buffers:

  /** A pool of `sets` sets, of `perSet` buffers of `bufferSize` bytes, for as long as the scope, which `allocate` is
    * of: `Buffers.open(8192, sets = 2, perSet = 1)(support.buffers())`.
    */
  def open(bufferSize: Int, sets: Int, perSet: Int)(using
      s: Scope^
  )(allocate: Int ->{s} ByteBuffer): Buffers^{s} =
    new Buffers(bufferSize, sets, perSet)(allocate)

  /** The buffers of a set, each as long as it is one's to use. Made once, with them: the pool has it untracked, and
    * whoever has it of the pool has it as a capability.
    */
  final class Set private[Buffers] (buffers: IndexedSeq[ByteBuffer]):
    this: Set^ =>
    def apply(at: Int): ByteBuffer^{this} = buffers(at)
    private[Buffers] def clear(): Unit = buffers.foreach(_.clear())
