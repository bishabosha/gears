package gears.async

import java.util.concurrent.CancellationException
import scala.util.Success

import language.experimental.captureChecking
import language.experimental.separationChecking

/** Cancels chosen pieces of work, wherever they run, while what is around them goes on.
  *
  * Cancelling a [[CompletionGroup]] cancels all that runs in it. A source cancels only the bodies that its `signal` is
  * asked to run (`CancelSignal.interrupts`), which may be in any number of groups. So a server can be told to accept no
  * more, and still serve the requests it has:
  * {{{
  * val stop = CancelSource()
  * Future { admin.stopAsked(); stop.cancel() }
  * while stop.signal.interrupts(accept()).map(serve).isDefined do ()
  * }}}
  * Whoever has the source can cancel, and whoever has only its signal cannot: keep the one, and pass on the other.
  */
final class CancelSource:
  private val group = CompletionGroup()

  /** What is given to those who are to be told, or whose work is to stop. */
  val signal: CancelSignal = new CancelSignal(group)

  /** Cancels what the signal is running, and whatever it is given from now on. It is done once and for all, from any
    * thread, and doing it again does nothing. It does not wait for what it cancels to have unwound.
    */
  def cancel(): Unit = group.cancel()

/** Whether a `CancelSource` was cancelled, and work that stops when it is.
  *
  * What is stopped has unwound before `interrupts` returns, and its caller is told with `None`, and not with a
  * `CancellationException`.
  */
final class CancelSignal private[async] (group: CompletionGroup):
  // The members of `group` are the groups of the bodies being run, and whoever is in `join`.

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

object CancelSignal:
  /** A signal that is never cancelled. */
  val never: CancelSignal = new CancelSignal(CompletionGroup.Unlinked) // which keeps no members
