package gears.async.streams

import gears.async.Async
import gears.async.Semaphore
import gears.async.io.ClosedChannelException

import java.nio.ByteBuffer
import java.util.ArrayDeque
import scala.language.experimental.captureChecking
import scala.language.experimental.separationChecking
import caps.unsafe.untrackedCaptures

/** A pool of buffers to read into and write from, lent in sets: at most `sets` of them, of `perSet` buffers of
  * `bufferSize` bytes, made by `allocate` when first wanted and then used again and again, so that whoever borrows one
  * allocates nothing of its own. How a buffer is made is the platform's (`StreamApp.IoSupport.buffers`). It may be used
  * from any thread, and calls `allocate` from whichever wants a buffer.
  *
  * It ends with the scope that `allocate` is of, as the memory of its buffers may be the scope's: whoever holds a set
  * still is ended first, whatever is lent for a call is waited for, and from then on it lends nothing.
  *
  * `sets` bounds what its borrowers do at once: one that wants a set while all are out waits for one to be given back.
  * Whoever needs several buffers together has them in one set: gathered one at a time, two could each have some of what
  * is left and wait for ever for the rest.
  */
private[async] sealed abstract class Buffers private (val bufferSize: Int, val sets: Int, perSet: Int)(
    scope: Scope^
):
  self: Buffers^ =>

  require(bufferSize > 0, s"A buffer has room for something: $bufferSize")
  require(sets > 0, s"A pool has sets of buffers: $sets")
  require(perSet > 0, s"A set has buffers: $perSet")

  /** Makes a buffer of `bufferSize` bytes. */
  protected def make(): ByteBuffer

  private val permits = Semaphore(sets)
  private val free = ArrayDeque[IndexedSeq[ByteBuffer]]() // under its own lock, as is `make`
  @untrackedCaptures private var ended = false // under the same

  // With a permit: a set, its buffers cleared, until it is given back.
  private def take(): Buffers.Set = free.synchronized:
    if ended then throw new ClosedChannelException
    val buffers = if free.isEmpty then IndexedSeq.fill(perSet)(make()) else free.pop()
    buffers.foreach(_.clear())
    new Buffers.Set(buffers)

  /** Has what is lent waited for. Those that wait for a set are told there is none. */
  private def end()(using Async^): Unit =
    free.synchronized { ended = true }
    val all = IndexedSeq.fill(sets)(permits.acquire())
    all.foreach(_.release())

  /** Refuses to open, in `s`, what is to hold a set, where `s` may end after the pool does. */
  def mustOutlast(s: Scope^): Unit = scope.mustOutlast(s)

  /** A set, its buffers cleared, until the scope ends, which is to be no later than the pool's. Waits while all are out.
    */
  def hold()(using s: Scope^, a: Async^): Buffers.Set^{s, this} =
    mustOutlast(s)
    val free = this.free
    Scope.bracket(permits.acquire())(_.release()): Unit
    Scope.bracket[{this}](take())(set => free.synchronized(free.push(set.end())))

  /** A set, as `hold` gives it, for as long as `f` takes, without a scope: for one read, or one write. Under
    * capture checking `f` keeps none of its buffers.
    */
  private[streams] def lend[A](f: Buffers.Set^ => A)(using Async^): A =
    permits.withPermit:
      val set = take()
      try f(set)
      finally free.synchronized(free.push(set.end()))

private[async] object Buffers:

  /** A pool of `sets` sets, of `perSet` buffers of `bufferSize` bytes, for as long as the scope, which `allocate` is
    * of: `Buffers.open(8192, sets = 2, perSet = 1)(support.buffers())`.
    */
  def open(bufferSize: Int, sets: Int, perSet: Int)(using
      s: Scope^,
      a: Async^
  )(allocate: Int ->{s} ByteBuffer): Buffers^{s} =
    Scope.bracket(new Buffers(bufferSize, sets, perSet)(s) { def make() = allocate(this.bufferSize) })(_.end())

  /** The buffers of a set, for one who has it: each is theirs for as long as the set is. Once it is given back they are
    * another's, and it fails whoever asks it for one with an `IOException`.
    */
  final class Set private[Buffers] (buffers: IndexedSeq[ByteBuffer]):
    self: Set^ =>

    @untrackedCaptures @volatile private var held: IndexedSeq[ByteBuffer] | Null = buffers

    def apply(at: Int): ByteBuffer^{this} =
      val held = this.held
      if held == null then throw new ClosedChannelException
      held(at)

    /** Its buffers, for the pool to have back. */
    private[Buffers] def end(): IndexedSeq[ByteBuffer] =
      val had = held.nn
      held = null
      had
