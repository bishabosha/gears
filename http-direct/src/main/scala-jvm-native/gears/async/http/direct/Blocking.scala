package gears.async.http.direct

import gears.async.Async
import gears.async.Future

import java.util.concurrent.CancellationException
import scala.util.Failure
import scala.util.Success

/** What blocks its thread, run where that is no worker's loss: on a thread of its own, while whoever asked for it waits
  * as gears code does. If that is cancelled the thread is interrupted, and left to end by itself.
  */
private[direct] object Blocking:
  def apply[T](body: => T)(using Async): T =
    val done = Future.Promise[T]()
    val thread = new Thread(
      () =>
        done.complete(
          try Success(body)
          catch case e: Throwable => Failure(e)
        ),
      "gears-blocking"
    )
    thread.setDaemon(true)
    thread.start()
    try done.asFuture.await
    catch
      case e: CancellationException =>
        thread.interrupt()
        throw e
