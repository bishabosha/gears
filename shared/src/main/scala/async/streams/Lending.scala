package gears.async.streams

import gears.async.Async
import gears.async.CancelSource
import gears.async.Semaphore
import gears.async.Uses

import java.util.concurrent.ConcurrentLinkedQueue
import scala.language.experimental.captureChecking

/** At most `count` of something, each lent to one borrower at a time, and lent again once it is given back: made when
  * there is none to lend again. Whoever wants one while all are out waits, and is told if this is closed meanwhile.
  */
private[streams] final class Lending[A <: AnyRef](count: Int)(make: () -> A):
  private val permits = Semaphore(count)
  private val free = ConcurrentLinkedQueue[A]()
  private val closing = CancelSource()

  /** Who is using any of what is lent, which closing waits for. */
  val uses = Uses()

  /** One that is lent: the borrower's until they give it back, which they do once. */
  final class Loan private[Lending] (val value: A, permit: Semaphore.Guard):
    def giveBack(): Unit =
      free.add(value)
      permit.release()

  /** One of them, or `null` once this is closed. */
  def take()(using Async^): Loan | Null =
    // Whether this is closed is looked at only by whoever has to wait: `uses` says so to the rest.
    val permit = permits.poll().orElse(closing.signal.interrupts(permits.acquire()))
    if permit.isEmpty then null
    else
      val before = free.poll()
      new Loan(if before != null then before else make(), permit.get)

  /** Lets no more be used, tells those who wait, and returns once none is in use. */
  def close()(using Async^): Unit =
    closing.cancel()
    uses.close()
