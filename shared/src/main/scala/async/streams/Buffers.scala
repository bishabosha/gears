package gears.async.streams

import gears.async.Async
import gears.async.Semaphore
import gears.async.Uses
import gears.async.io.ClosedChannelException

import java.nio.ByteBuffer
import java.util.ArrayDeque
import java.util.HashSet
import scala.language.experimental.captureChecking

import caps.unsafe.unsafeAssumePure

/** A pool of buffers to read into and write from, lent in sets: at most `count` sets, of `each` buffers of `bufferSize`
  * bytes, made by `allocate` when first wanted and then used again and again, so that whoever borrows one allocates
  * nothing of its own. How a buffer is made is the platform's (`StreamApp.IoSupport.buffers`). It may be used from any
  * thread, and calls `allocate` from whichever wants a buffer.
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
private[async] final class Buffers private (val bufferSize: Int, val count: Int, each: Int)(
    allocate: Int => ByteBuffer
)(using
    Opening^
) extends Resource:
  require(bufferSize > 0, s"A buffer has room for something: $bufferSize")
  require(count > 0, s"A pool has buffers: $count")
  require(each > 0, s"A set has buffers: $each")

  private val permits = Semaphore(count)

  // Under this one's lock, as is `allocate`, which so is not called once this is closed.
  private val free = ArrayDeque[IndexedSeq[ByteBuffer]]()
  private val out = HashSet[Held]()
  private var closed = false

  /** A set, its buffers cleared, for as long as it is not ended. Waits while all are out. Fails, with a
    * `ClosedChannelException`, once the pool is closed.
    */
  private[streams] def take()(using Async^): Held =
    val permit = permits.acquire()
    try
      synchronized:
        if closed then throw new ClosedChannelException()
        val set = if free.isEmpty then IndexedSeq.fill(each)(allocate(bufferSize)) else free.pop()
        set.foreach(_.clear())
        // Unchecked: giving a set back uses nothing of the scope's, and may be done after it.
        val held = new Held(set, unsafeAssumePure(back(_, permit)))
        out.add(held)
        held
    catch
      case e: Throwable =>
        permit.release()
        throw e

  private def back(held: Held, permit: Semaphore.Guard): Unit =
    synchronized:
      out.remove(held)
      free.push(held.buffers)
    permit.release()

  /** As `take`, until the scope ends. */
  def hold()(using o: Scope^, a: Async^): Held^{o, this} = Scope.bracket[{this}](take())(_.uses.end())

  /** The first buffer of a set, as `take` gives it, for as long as `f` takes: one read, or one write. */
  private[streams] inline def lend[A](inline f: ByteBuffer^ => A)(using Async^): A =
    val held = take()
    try held.use(f(held.buffers(0)))
    finally held.uses.end()

  /** Lends no more, ends what is out, and is done once none of it is in use: the buffers' memory may be freed then. */
  def release()(using Ending^, Async^): Unit =
    val all = synchronized:
      closed = true
      out.toArray(new Array[Held](0))
    all.foreach(_.uses.end())
    all.foreach(_.uses.close())

private[async] object Buffers:

  /** A pool of `count` sets, of `each` buffers of `bufferSize` bytes, until the scope ends. What `allocate` is made of
    * the scope is there for as long as the pool is, being opened first: `Buffers.open(8192, 2)(support.buffers())`.
    */
  def open(bufferSize: Int, count: Int, each: Int = 1)(using
      s: Scope^,
      a: Async^
  )(allocate: Int ->{s} ByteBuffer): Buffers^{s} =
    Resource.open(new Buffers(bufferSize, count, each)(allocate))

/** A set of a pool's buffers, until it is ended: by whoever has it, or by the pool, as its own scope ends. What is done
  * with the buffers is done in `use`, by any number at once, and none is begun after the end. They are the pool's again
  * once this has ended and nothing is using them, and not before: a read that is under way as its connection's scope
  * ends, begun by one who does not end with it, goes on with a buffer that is nobody else's.
  *
  * Whose turn it is with one of them is for whoever uses it to say, as with a `Semaphore`.
  */
private[async] final class Held private[streams] (val buffers: IndexedSeq[ByteBuffer], back: Held -> Unit):
  private[async] val uses = Uses(() => back(this))

  /** Does `body`, which uses the buffers. Fails, with a `ClosedChannelException`, once this has ended. */
  inline def use[A](inline body: A): A = uses.use(body)(throw new ClosedChannelException())
