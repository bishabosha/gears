package gears.async.streams

import gears.async.Async
import gears.async.CompletionGroup
import gears.async.Future
import gears.async.Listener

import java.util.concurrent.CancellationException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import scala.util.Failure
import scala.util.Success
import scala.util.Try

import language.experimental.captureChecking

/** A request to stop, made once and for all, of whatever was given it: a server that then accepts no more, a stream
  * that ends there (`Stream.until`), a wait that is given up (`interrupts`). It is made by whoever decides that what
  * was given it is to stop while the program goes on, as a server is taken out of service:
  * {{{
  * val shutdown = Shutdown()
  * Future { admin.stopAsked(); shutdown.request() }
  * server.sessions(serve, shutdown).parJoin(server.connections).until(shutdown, grace = 10.seconds).foreachDrop
  * }}}
  * A process that is told to end makes no such request: its programs are cancelled (`Io.run`), and unwind. It may be
  * asked for from any thread, and any number of times: the first is the request. There is no taking it back.
  */
final class Shutdown:
  private val made = Future.Promise[Unit]()
  private val asked = AtomicBoolean(false)

  /** Asks for the stop. */
  def request(): Unit = if asked.compareAndSet(false, true) then made.complete(Success(()))

  /** Whether the stop has been asked for. */
  def requested: Boolean = asked.get()

  /** Waits until the stop is asked for. */
  def join()(using Async^): Unit = if !asked.get() then made.awaitResult: Unit

  /** Runs `body` until it returns or the stop is asked for: its value, or `None` if it was stopped, in which case it is
    * cancelled where it waits, and has unwound when this returns. With the stop asked for before, `body` is not run at
    * all. A `body` that returns a value has it returned, even as the stop is asked for.
    *
    * A `body` that fails is the caller's failure, stopped or not: only its cancellation by the stop is `None`. If the
    * caller is itself cancelled, that is its cancellation as anywhere else.
    */
  def interrupts[T](body: Async^ ?=> T)(using async: Async^): Option[T] =
    if asked.get() then None
    else if !async.cancelsWaits then beside(body)
    else
      // `body` is run here, in a group that the request cancels: no future is made for it.
      val group = CompletionGroup().link()
      val stopped = AtomicBoolean(false)
      val stop = Listener.acceptingListener[Try[Unit]] { (_, _) =>
        stopped.set(true)
        group.cancel()
      }
      Async.withNewCompletionGroup(group) {
        // Told at once if the request was made since it was looked for.
        made.onComplete(stop)
        try
          if stopped.get() then None
          else
            try Some(body)
            catch
              // Its cancellation by the request, and not by whoever cancelled the caller.
              case _: CancellationException if stopped.get() && !async.group.isCancelled => None
        finally made.dropListener(stop)
      }

  /** `interrupts`, of a caller whose own waits are not cancelled: the root of a program. `body` is run in a future,
    * which is, and what became of it is kept apart from the future's result, which is lost to its cancellation.
    */
  private def beside[T](body: Async^ ?=> T)(using Async^): Option[T] =
    Async.group { spawn ?=>
      val ended = AtomicReference[Try[T] | Null](null)
      val running = Future {
        if !asked.get() then
          ended.set(
            try Success(body)
            catch case e: Throwable => Failure(e)
          )
      }
      if Async.either(running, made).awaitResult.isRight then
        running.cancel()
        running.awaitResult: Unit
      val stopped = asked.get()
      ended.get() match
        case null                                         => None
        case Success(value)                               => Some(value)
        case Failure(_: CancellationException) if stopped => None
        case Failure(e)                                   => throw e
    }
