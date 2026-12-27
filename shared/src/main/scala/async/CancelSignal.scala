package gears.async

import java.util.concurrent.CancellationException
import scala.util.Success

import language.experimental.captureChecking

/** Cancels chosen pieces of work, wherever they run, while what is around them goes on.
  *
  * Cancelling a [[CompletionGroup]] cancels all that runs in it. A `CancelSignal` cancels only the bodies given to
  * `interrupts`, which may be in any number of groups, and whoever called `interrupts` is told of it with `None` and
  * not with a `CancellationException`. So a server can be told to accept no more, and still serve the requests it has:
  * {{{
  * val stop = CancelSignal()
  * Future { admin.stopAsked(); stop.cancel() }
  * while stop.interrupts(accept()).map(serve).isDefined do ()
  * }}}
  * It is cancelled once and for all, from any thread; cancelling it again does nothing.
  */
final class CancelSignal:
  // Its members are the groups of the bodies being run, and whoever is in `join`.
  private val group = CompletionGroup()

  /** Cancels what `interrupts` is running, and whatever it is given from now on. */
  def cancel(): Unit = group.cancel()

  /** Whether it has been cancelled. */
  def isCancelled: Boolean = group.isCancelled

  /** Waits until it is cancelled. */
  def join()(using Async^): Unit =
    if !isCancelled then
      val cancelled = Future.Promise[Unit]()
      val waiting = new Cancellable:
        def cancel(): Unit = cancelled.complete(Success(()))
      group.add(waiting)
      try cancelled.awaitResult: Unit
      finally group.drop(waiting)

  /** Runs `body` until it returns or this is cancelled: its value, or `None` if it was cancelled by this, in which case
    * it has unwound when this returns. If this was cancelled before, `body` is not run at all. A `body` that returns a
    * value has it returned, even as this is cancelled.
    *
    * A `body` that fails is the caller's failure, whether or not this was cancelled: only its cancellation by this is
    * `None`. If the caller is itself cancelled, that is its cancellation as anywhere else.
    */
  def interrupts[T](body: Async^ ?=> T)(using async: Async^): Option[T] =
    if isCancelled then None
    // The waits of a program's root are not cancelled with their group, and those of a future are.
    else if !async.cancelsWaits then Async.group(Future(interrupts(body)).await)
    else
      val running = CompletionGroup().link()
      Async.withNewCompletionGroup(running):
        group.add(running) // which cancels it, if this has been cancelled since
        try if running.isCancelled && !async.group.isCancelled then None else Some(body)
        catch
          // Its cancellation by this, and not by whoever cancelled the caller.
          case _: CancellationException if running.isCancelled && !async.group.isCancelled => None
        finally group.drop(running)
