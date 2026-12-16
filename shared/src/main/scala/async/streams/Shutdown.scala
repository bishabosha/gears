package gears.async.streams

import gears.async.Async
import gears.async.Future

import java.util.concurrent.atomic.AtomicBoolean
import scala.util.Success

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

  /** Runs `body`, in a future of its own, until it returns or the stop is asked for: its value, or `None` if it was
    * stopped, in which case it is cancelled where it is and waited for. A `body` that fails is the caller's failure.
    * With the stop asked for before, `body` is not run at all.
    */
  def interrupts[T](body: Async^ ?=> T)(using Async^): Option[T] =
    if asked.get() then None
    else
      Async.group { spawn ?=>
        val running = Future(body)
        Async.either(running, made).awaitResult match
          case Left(ended) => Some(ended.get)
          case Right(_)    =>
            // It may have returned as the request was made: what it returned is not thrown away.
            running.poll() match
              case Some(Success(value)) => Some(value)
              case _                    => None
      }
