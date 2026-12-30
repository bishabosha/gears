package gears.async

import java.util.concurrent.atomic.AtomicInteger
import scala.language.experimental.captureChecking
import scala.language.experimental.separationChecking
import scala.util.Success

/** Counts who is using something, so that it is let go of when nobody is, and not before. Once this is ended no use
  * begins, those that had begun go on, and the last of them, as it is over, does `last`: or the end does, if there is
  * none.
  *
  * It says nothing of how many use the thing at once, which is a [[Semaphore]]'s to bound. It may be used from any
  * thread, and a use begins and is over without waiting and without a lock.
  */
private[async] final class Uses(last: () -> Unit = () => ()):
  // How many uses are under way, and from the end on, as many more than `Ended`, which is less than any.
  private val count = AtomicInteger(0)
  private val over = Future.Promise[Unit]()

  /** Begins a use, which is over with `leave`: unless this has ended, and then it is `false`. */
  def enter(): Boolean = count.getAndUpdate(n => if n >= 0 then n + 1 else n) >= 0

  /** A use is over. Called once for each that `enter` began. */
  def leave(): Unit = if count.decrementAndGet() == Uses.Ended then finish()

  /** Does `body` in a use of its own, or `ended` if this has ended. */
  inline def use[A](inline body: A)(inline ended: A): A =
    if enter() then
      try body
      finally leave()
    else ended

  /** Lets no more uses begin. Doing it again does nothing. */
  def end(): Unit = if count.getAndUpdate(n => if n >= 0 then n + Uses.Ended else n) == 0 then finish()

  /** Whether no more uses begin. */
  def isEnded: Boolean = count.get() < 0

  /** Whether this has ended, and no use is under way. */
  def isOver: Boolean = count.get() == Uses.Ended

  /** Ends this, and waits until the last use is over. */
  def close()(using Async^): Unit =
    end()
    over.asFuture.await

  // Once: the count comes to `Ended` as this is ended with no use under way, or else as the last of them is over.
  private def finish(): Unit =
    try last()
    finally over.complete(Success(()))

private[async] object Uses:
  private inline val Ended = Int.MinValue
