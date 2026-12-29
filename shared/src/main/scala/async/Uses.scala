package gears.async

import java.util.concurrent.atomic.AtomicInteger
import scala.language.experimental.captureChecking
import scala.util.Success

/** Counts who is using something, so that what they use is let go of when nobody is, and not before. Once it has been
  * ended no use begins, those that had begun go on, and the last of them, as it is over, does what was asked for then
  * (`whenUnused`).
  *
  * It says nothing of how many use the thing at once, which is a [[Semaphore]]'s to bound, nor of what it is. It may be
  * used from any thread, and a use begins and is over without waiting and without a lock.
  */
private[async] final class Uses:
  // How many uses are under way, and from the end on, as many more than `Ended`, which is less than any.
  private val count = AtomicInteger(0)

  // Under this one's lock.
  private var over = false
  private var last: List[() -> Unit] = Nil

  /** Begins a use, which is over with `leave`: unless this has ended, and then it is `false`. */
  def enter(): Boolean =
    var now = count.get()
    while now >= 0 && !count.compareAndSet(now, now + 1) do now = count.get()
    now >= 0

  /** A use is over. Called once for each that `enter` began. */
  def leave(): Unit = if count.decrementAndGet() == Uses.Ended then finish()

  /** Does `body` in a use of its own, or `ended` if this has ended. */
  inline def use[A](inline body: A)(inline ended: A): A =
    if enter() then
      try body
      finally leave()
    else ended

  /** Lets no more uses begin. Doing it again does nothing. */
  def end(): Unit =
    var now = count.get()
    while now >= 0 && !count.compareAndSet(now, now + Uses.Ended) do now = count.get()
    if now == 0 then finish()

  /** Whether no more uses begin. */
  def isEnded: Boolean = count.get() < 0

  /** Whether this has ended, and the last use is over. */
  def isOver: Boolean = count.get() == Uses.Ended

  /** Has `what` done once this has ended and the last use is over: by whoever ends that, or now, if it is so already.
    */
  def whenUnused(what: () -> Unit): Unit =
    val now = synchronized {
      if !over then last = what :: last
      over
    }
    if now then what()

  /** Ends this, and waits until the last use is over. */
  def close()(using Async^): Unit =
    end()
    if !isOver then
      val unused = Future.Promise[Unit]()
      whenUnused(() => unused.complete(Success(())))
      unused.asFuture.awaitResult: Unit

  // Once: the count comes to `Ended` as this is ended with no use under way, or else as the last of them is over.
  private def finish(): Unit =
    val all = synchronized {
      over = true
      val all = last
      last = Nil
      all
    }
    all.foreach(_())

private[async] object Uses:
  private inline val Ended = Int.MinValue
