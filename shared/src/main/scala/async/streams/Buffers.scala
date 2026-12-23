package gears.async.streams

import gears.async.Async
import gears.async.Semaphore

import java.nio.ByteBuffer
import java.util.concurrent.ConcurrentLinkedQueue
import scala.language.experimental.captureChecking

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

  private val free = ConcurrentLinkedQueue[ByteBuffer]()
  private val out = Semaphore(count) // a permit for each buffer that may be out

  /** A buffer for whoever has `permit`, which is given back if there is none to be had, as where there is no memory. */
  private def take(permit: Semaphore.Guard): ByteBuffer =
    val pooled = free.poll()
    if pooled != null then pooled
    else
      try allocate(bufferSize)
      catch
        case e: Throwable =>
          permit.release()
          throw e

  /** One of the buffers, cleared, for as long as `f` takes: what `borrow` gives, for a borrowing as short as one read
    * or one write, with nothing made for it but the buffer the first time. Waits while all of them are out.
    */
  private[streams] inline def lend[A](inline f: ByteBuffer^ => A)(using Async): A =
    val permit = out.acquire()
    val buffer = take(permit)
    try f(buffer)
    finally
      buffer.clear()
      free.add(buffer)
      permit.release()

  /** One of the buffers, cleared, until the scope ends. Waits while all of them are out. */
  def borrow()(using o: Scope^, a: Async^): ByteBuffer^{o} =
    val permit = out.acquire()
    Scope.bracket(take(permit)) { buffer =>
      buffer.clear()
      free.add(buffer)
      permit.release()
    }
