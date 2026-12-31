package gears.async.streams

import gears.async.Async
import gears.async.Semaphore
import gears.async.io.ClosedChannelException
import gears.async.uninterruptible

import scala.collection.mutable

/** What uses something that is lent until a scope ends, as the connections of a client use its buffers. Those that have
  * not ended by then are ended first, whatever longer scope they were opened in, and so what was lent is freed with no
  * one left to use it (`Scope.borrowing`).
  */
private[async] final class Borrowers:
  // Under the monitor: in the order they came, or `null` once they have been ended.
  private var open: mutable.LinkedHashSet[Borrowers.One] | Null = mutable.LinkedHashSet()

  /** One more, which `close` ends. Fails with an `IOException` once these have been ended. */
  private[streams] def add(close: Async ?=> Unit): Borrowers.One =
    val one = new Borrowers.One(this, async => close(using async))
    synchronized:
      val open = this.open
      if open == null then throw new ClosedChannelException
      open += one
    one

  /** Ends those there are, the first that came first, as what it opened may have come after it. The first failure is
    * thrown at the end of it, with the others suppressed in it.
    */
  def end()(using Async): Unit =
    var failure: Throwable | Null = null
    var next = first()
    while next != null do
      try next.end()
      catch case e: Throwable => if failure == null then failure = e else if e ne failure then failure.addSuppressed(e)
      next = first()
    if failure != null then throw failure

  private def first(): Borrowers.One | Null = synchronized:
    val open = this.open
    if open == null then null
    else if open.isEmpty then
      this.open = null // none comes after the last
      null
    else open.head

  private def drop(one: Borrowers.One): Unit = synchronized:
    if open != null then open.nn -= one

private[async] object Borrowers:

  /** One that borrows, which its own scope ends, or the lender's, whichever is first. */
  private[streams] final class One private[Borrowers] (from: Borrowers, close: Async => Unit):
    private val turn = Semaphore(1)
    private var ended = false // with the turn

    /** Ends it, once: whoever comes second waits until it has. */
    def end()(using Async): Unit = uninterruptible:
      turn.withPermit:
        if !ended then
          ended = true
          try close(summon)
          finally from.drop(this)
