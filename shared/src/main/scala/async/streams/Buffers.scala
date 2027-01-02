package gears.async.streams

import gears.async.Async
import gears.async.Semaphore
import gears.async.io.ClosedChannelException

import java.nio.ByteBuffer
import java.util.ArrayDeque
import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.CollectionConverters.*
import scala.language.experimental.captureChecking
import scala.language.experimental.separationChecking
import caps.unsafe.unsafeAssumePure
import caps.unsafe.untrackedCaptures

/** A pool of buffers to read into and write from, lent in sets: at most `sets` of them, of `perSet` buffers of
  * `bufferSize` bytes, made by `allocate` when first wanted and then used again and again, so that whoever borrows one
  * allocates nothing of its own. How a buffer is made is the platform's (`StreamApp.IoSupport.buffers`). It may be used
  * from any thread, and calls `allocate` from whichever wants a buffer.
  *
  * It ends with the scope that `allocate` is of, as the memory of its buffers may be the scope's, and from then on it
  * lends nothing. A set is held in the pool's scope or in one within it, which ends first, and which capture checking
  * holds its holders to (`net.StreamClient.connect`). Where captures are not checked and a set is held still, its
  * holder is stopped, and the pool's end fails with an `IllegalStateException`.
  *
  * `sets` bounds what its borrowers do at once: one that wants a set while all are out waits for one to be given back.
  * Whoever needs several buffers together has them in one set: gathered one at a time, two could each have some of what
  * is left and wait for ever for the rest.
  */
private[async] sealed abstract class Buffers private (val bufferSize: Int, val sets: Int, perSet: Int):
  self: Buffers^ =>

  require(bufferSize > 0 || perSet == 0, s"A buffer has room for something: $bufferSize")
  require(sets > 0, s"A pool has sets of buffers: $sets")
  require(perSet >= 0, s"A set has buffers, or none: $perSet")

  /** Makes a buffer of `bufferSize` bytes. */
  protected def make(): ByteBuffer

  private val permits = Semaphore(sets)
  private val free = ArrayDeque[IndexedSeq[ByteBuffer]]() // under its own lock, as is `make`
  @untrackedCaptures private var ended = false // under the same
  private val held = java.util.HashMap[Buffers.Set, Semaphore.Guard]() // those held for a scope, and their permits

  // With a permit: a set, its buffers cleared, until it is given back. Held, if the permit is given to keep with it.
  private def take(permit: Semaphore.Guard | Null): Buffers.Set = free.synchronized:
    if ended then throw new ClosedChannelException
    val buffers = if free.isEmpty then IndexedSeq.fill(perSet)(make()) else free.pop()
    buffers.foreach(_.clear())
    val set = new Buffers.Set(buffers)
    if permit != null then held.put(set, permit): Unit
    set

  /** Waits for the sets that are lent, which is not long. None is held still, where each was held in this pool's scope
    * or in one within it: one that is held was held in a scope that ends later, which is a mistake. Its holder is
    * stopped, as it said it is to be (`Set.stoppedBy`), its set taken back, and the mistake reported, by an
    * `IllegalStateException`. Those that wait for a set are told there is none.
    */
  private def end()(using Async^): Unit =
    val left = free.synchronized:
      ended = true
      held.keySet.iterator.asScala.toVector
    val failed = left.flatMap: set =>
      try
        set.stopped()
        None
      catch case e: Exception => Some(e)
      finally Buffers.giveBack(free, held, set)
    permits.joinAll()
    if left.nonEmpty then
      val mistake = new IllegalStateException(
        s"${left.size} of these buffers' sets were held still as the buffers ended, by what was opened in a scope " +
          "that ends later: it has been closed"
      )
      failed.foreach(mistake.addSuppressed)
      throw mistake

  /** A set, its buffers cleared, until the scope ends, which is to be no later than the pool's: see `end`. Waits while
    * all are out.
    */
  def hold()(using s: Scope^, a: Async^): Buffers.Set^{s, this} =
    val (free, held) = (this.free, this.held)
    Scope.bracket[{this}] {
      val permit = permits.acquire()
      try take(permit)
      catch
        case e: Throwable =>
          permit.release()
          throw e
    }(Buffers.giveBack(free, held, _))

  /** A set, as `hold` gives it, for as long as `f` takes, without a scope: for one read, or one write. Under
    * capture checking `f` keeps none of its buffers.
    */
  private[streams] def lend[A](f: Buffers.Set^ => A)(using Async^): A =
    permits.withPermit:
      val set = take(null)
      try f(set)
      finally free.synchronized(free.push(set.end()))

private[async] object Buffers:

  // A held set is given back once: by its scope, or by the pool if that ends first.
  private def giveBack(
      free: ArrayDeque[IndexedSeq[ByteBuffer]],
      held: java.util.HashMap[Set, Semaphore.Guard],
      set: Set^
  ): Unit =
    val permit = free.synchronized:
      val permit = held.remove(set)
      if permit != null then free.push(set.end())
      permit
    if permit != null then permit.release()

  /** A pool of `sets` sets, of `perSet` buffers of `bufferSize` bytes, for as long as the scope, which `allocate` is
    * of: `Buffers.open(8192, sets = 2, perSet = 1)(support.buffers())`.
    */
  def open(bufferSize: Int, sets: Int, perSet: Int)(using
      s: Scope^,
      a: Async^
  )(allocate: Int ->{s} ByteBuffer): Buffers^{s} =
    Scope.bracket(new Buffers(bufferSize, sets, perSet) { def make() = allocate(this.bufferSize) })(_.end())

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

    @untrackedCaptures @volatile private var stop: (Async => Unit) | Null = null
    @untrackedCaptures private var over = false // under this: the pool has ended

    /** Says how whatever reads into these buffers and writes from them is stopped, should the pool end while the set
      * is held: `stop` returns once none of it is under way, and none begins. Fails with an `IOException` if the pool
      * has ended already.
      */
    def stoppedBy(stop: Async^ ?=> Unit): Unit = synchronized:
      if over then throw new ClosedChannelException
      this.stop = unsafeAssumePure((a: Async^) => stop(using a))

    /** Has whatever reads into these buffers and writes from them closed by `close`, once: when the scope ends, or
      * when the pool does, if that is first, which is a mistake (`Buffers.end`). Whoever asks second waits for the
      * first. `close` returns once no read or write is under way, and none begins. Fails with an `IOException` if the
      * pool has ended already, and the scope then closes it.
      */
    def closedBy(using s: Scope^, a: Async^)(close: s.Deferred): Unit =
      val turn = Semaphore(1)
      val closed = AtomicBoolean(false)
      val once: s.Deferred = turn.withPermit(if closed.compareAndSet(false, true) then close)
      Scope.defer(once)
      stoppedBy(once)

    /** The pool has ended: whatever uses the buffers is stopped. */
    private[Buffers] def stopped()(using Async^): Unit =
      val stop = synchronized:
        over = true
        this.stop
      if stop != null then stop(summon[Async])

    /** Its buffers, for the pool to have back. */
    private[Buffers] def end(): IndexedSeq[ByteBuffer] =
      val had = held.nn
      held = null
      had
