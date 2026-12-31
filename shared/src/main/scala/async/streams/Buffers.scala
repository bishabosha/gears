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
private[async] sealed abstract class Buffers private (val bufferSize: Int, val sets: Int, perSet: Int)
    extends caps.SharedCapability:
  require(bufferSize > 0, s"A buffer has room for something: $bufferSize")
  require(sets > 0, s"A pool has sets of buffers: $sets")
  require(perSet > 0, s"A set has buffers: $perSet")

  /** Makes a buffer of `bufferSize` bytes. */
  protected def make(): ByteBuffer

  private val permits = Semaphore(sets)
  private val free = ArrayDeque[IndexedSeq[ByteBuffer]]() // under its own lock, as is `make`

  // With a permit: the buffers of a set, cleared, until they are given back.
  private def take(): IndexedSeq[ByteBuffer] = free.synchronized:
    val buffers = if free.isEmpty then IndexedSeq.fill(perSet)(make()) else free.pop()
    buffers.foreach(_.clear())
    buffers

  /** A set, its buffers cleared, until the scope ends. Waits while all are out. */
  def hold()(using s: Scope^, a: Async^): Buffers.Set^{s, this} = Scope.extend[{this}]:
    val free = this.free
    Scope.bracket(permits.acquire())(_.release()): Unit
    Scope.bracket[{this}](new Buffers.Set(take()))(set => free.synchronized(free.push(set.buffers)))

  /** A set, as `hold` gives it, for as long as `f` takes, without a scope: for one read, or one write. Under
    * capture checking `f` keeps none of its buffers.
    */
  private[streams] def lend[A](f: Buffers.Set => A)(using Async^): A =
    permits.withPermit:
      val buffers = take()
      try f(new Buffers.Set(buffers))
      finally free.synchronized(free.push(buffers))

private[async] object Buffers:

  /** A pool of `sets` sets, of `perSet` buffers of `bufferSize` bytes, for as long as the scope, which `allocate` is
    * of: `Buffers.open(8192, sets = 2, perSet = 1)(support.buffers())`.
    */
  def open(bufferSize: Int, sets: Int, perSet: Int)(using
      s: Scope^,
      a: Async^
  )(allocate: Int ->{s} ByteBuffer): Buffers^{s} =
    Scope.bracket(new Buffers(bufferSize, sets, perSet) { def make() = allocate(this.bufferSize) })(_ => ())

  /** The buffers of a set, for one who has it: each is theirs for as long as the set is. */
  final class Set private[Buffers] (private[Buffers] val buffers: IndexedSeq[ByteBuffer]) extends caps.SharedCapability:
    def apply(at: Int): ByteBuffer^{this} = buffers(at)
