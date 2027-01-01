package gears.async.streams

import gears.async.Async
import gears.async.Future
import gears.async.io.ClosedChannelException
import gears.async.uninterruptible

import java.util.concurrent.CancellationException
import scala.util.control.NonFatal
import scala.util.{Failure, Success}

import language.experimental.captureChecking
import language.experimental.separationChecking
import caps.unsafe.unsafeAssumePure

/** What is open until it is ended, or its owner is: a scope, a future of which opened it, in a scope of its own, and
  * holds that open.
  */
private[async] final class Owned[+A] private (val value: A, life: Future[Unit]):

  /** Has it closed, and waits until it is. */
  def end()(using Async^): Unit =
    life.cancel()
    uninterruptible(life.awaitResult) match
      case Failure(e) if !e.isInstanceOf[CancellationException] => throw e
      case _                                                    => ()

  /** Has it closed, without waiting. */
  def cancel(): Unit = life.cancel()

private[async] object Owned:

  /** Opens something in a future of `owner`'s, and so has it closed before anything opened in `owner` is released, if
    * it is not ended earlier. Fails with an `IOException` if `owner` has ended.
    */
  def open[X^, A](owner: Scope^)(using
      a: Async^
  )[B^](
      body: (s: Scope.Of[X]^, own: Async^) ?->{B} A
  ): Owned[A] =
    // Unchecked: only spawned with, which waits for nothing of the caller's.
    val spawn = unsafeAssumePure(owner.spawn)
    def over = spawn.group.isCancelled
    if over then throw new ClosedChannelException
    val opened = Future.Promise[A]()
    val life = Future {
      try
        Scope.run[X]:
          opened.complete(Success(body))
          try Future.Promise[Unit]().await
          catch case _: CancellationException => () // so that what closing it fails with is the future's failure
      catch
        case e: Throwable =>
          opened.complete(Failure(e)) // which does nothing if it was opened
          throw e
    }(using spawn, spawn)
    try Owned(opened.await, life)
    catch
      case e: Throwable =>
        life.cancel()
        uninterruptible(life.awaitResult): Unit
        val late = e.isInstanceOf[CancellationException] && over && !a.group.isCancelled
        throw if late then new ClosedChannelException else e

  /** Opens what uses something of `owner`'s, for `s`: it is closed when the first of them ends. */
  def borrowing[X^, Y^](owner: Scope^)(using
      s: Scope^,
      a: Async^
  )[A, B^](
      body: (inner: Scope.Of[Y]^, own: Async^) ?->{B} A^{inner, X}
  ): A^{s, X} =
    // Unchecked: what it is made of is said in the result's type, and it is closed no later than `s` is.
    val owned = open[Y, A](owner)(unsafeAssumePure(body))
    Scope.defer(owned.end())
    owned.value
