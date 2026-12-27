import gears.async.*
import gears.async.default.given

import java.util.concurrent.CancellationException
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import scala.util.Failure
import scala.util.Success
import scala.util.Try

/** What `CancelSignal.interrupts` makes of its body: run where it is called, and stopped by the signal alone. */
class CancelSignalBehavior extends munit.FunSuite:

  /** `body` twice: where a program begins, whose waits are not cancelled, and in a future, whose waits are. The first
    * has its body run in a future beside it, and the second where it is: the same is to be seen of both.
    */
  private def each(body: Async.Spawn ?=> Unit)(using Async.Spawn): Unit =
    body
    Future(body).await

  /** A wait that nothing ends but its cancellation. */
  private def never()(using Async): Nothing = Future.Promise[Nothing]().asFuture.await

  test("what is not stopped returns its value, or fails with its own failure, and may wait") {
    Async.fromSync:
      each:
        val shutdown = CancelSignal()
        assertEquals(shutdown.interrupts(1 + 1), Some(2))
        val failed = Try(shutdown.interrupts[Int](throw new IllegalStateException("its own")))
        assert(failed.failed.toOption.exists(_.isInstanceOf[IllegalStateException]), s"$failed")
        val later = Future.Promise[Int]()
        val waited = Future(shutdown.interrupts(later.asFuture.await))
        later.complete(Success(3))
        val got = waited.await
        assertEquals(got, Some(3))
        assert(!shutdown.isCancelled)
  }

  test("what waits is stopped where it waits, has unwound when that is known, and nothing is begun after") {
    Async.fromSync:
      each:
        val shutdown = CancelSignal()
        val waiting = Future.Promise[Unit]()
        val unwound = AtomicInteger(0)
        val asking = Future:
          waiting.asFuture.await
          shutdown.cancel()
          shutdown.cancel() // as often as it likes
        val stopped = shutdown.interrupts[Int]:
          try
            waiting.complete(Success(()))
            never()
          finally unwound.incrementAndGet()
        assertEquals((stopped, unwound.get()), (None, 1))
        asking.await
        val after = shutdown.interrupts(unwound.incrementAndGet())
        assertEquals((after, unwound.get()), (None, 1))
        // Whoever called it is not stopped: it waits as before.
        val still = Future(4).await
        assertEquals(still, 4)
  }

  test("what the body spawned is stopped with it, and waited for") {
    Async.fromSync:
      each:
        val shutdown = CancelSignal()
        val waiting = Future.Promise[Unit]()
        val unwound = AtomicInteger(0)
        val asking = Future:
          waiting.asFuture.await
          shutdown.cancel()
        val stopped = shutdown.interrupts[Int]:
          Async.group:
            val beside = Future:
              try
                waiting.complete(Success(()))
                never()
              finally unwound.incrementAndGet()
            beside.await
        assertEquals((stopped, unwound.get()), (None, 1))
        asking.await
  }

  test("a body that returns a value as it is stopped has it returned, and one that fails then has failed") {
    Async.fromSync:
      each:
        // The request is the body's own, so that it is made at a known place: before it returns, and before it waits.
        val first = CancelSignal()
        val returned = first.interrupts { first.cancel(); 5 }
        assertEquals(returned, Some(5))
        val second = CancelSignal()
        val kept = second.interrupts:
          second.cancel()
          try never()
          catch case _: CancellationException => 7
        assertEquals(kept, Some(7))
        val third = CancelSignal()
        val failed = Try:
          third.interrupts[Int]:
            third.cancel()
            try never()
            catch case _: CancellationException => throw new IllegalStateException("on its way out")
        assert(failed.failed.toOption.exists(_.isInstanceOf[IllegalStateException]), s"$failed")
        val fourth = CancelSignal()
        val stopped = fourth.interrupts[Int] { fourth.cancel(); never() }
        assertEquals(stopped, None)
  }

  test("a caller that is cancelled is cancelled, whether or not the stop was asked for as well") {
    Async.fromSync:
      // 0: cancelled alone. 1: cancelled, then asked to stop. 2: asked to stop, then cancelled.
      for order <- 0 to 2 do
        val shutdown = CancelSignal()
        val waiting, caught, gate = Future.Promise[Unit]()
        val outcome = AtomicReference[Try[Option[Int]] | Null](null)
        val run = Future:
          outcome.set(Try {
            shutdown.interrupts[Int]:
              try
                waiting.complete(Success(()))
                never()
              catch
                case e: CancellationException =>
                  // Held here, cancelled, until the test has done the rest.
                  caught.complete(Success(()))
                  Try(uninterruptible(gate.asFuture.await))
                  throw e
          })
        waiting.asFuture.await
        if order == 2 then shutdown.cancel() else run.cancel()
        caught.asFuture.await
        if order == 1 then shutdown.cancel()
        if order == 2 then run.cancel()
        gate.complete(Success(()))
        run.awaitResult
        val made = outcome.get()
        assert(made != null && made.nn.failed.toOption.exists(_.isInstanceOf[CancellationException]), s"$order: $made")
  }

  test("a stop is of what it was given: not of what is around it, and all of what is within it") {
    Async.fromSync:
      each:
        val outer, inner = CancelSignal()
        val within = outer.interrupts(inner.interrupts[Int] { inner.cancel(); never() })
        assertEquals(within, Some(None))
        assert(!outer.isCancelled)
        val around = CancelSignal()
        val left = AtomicInteger(0)
        val all = around.interrupts:
          val got = CancelSignal().interrupts[Int] { around.cancel(); never() }
          left.incrementAndGet() // not reached: the one within was cancelled, not stopped
          got
        assertEquals((all, left.get()), (None, 0))
  }

  test("a request that comes as the body begins, waits or ends is a value or none, and never a failure") {
    Async.fromSync:
      each:
        for round <- 1 to 1000 do
          val shutdown = CancelSignal()
          val ends = Future.Promise[Int]()
          val unwound = AtomicInteger(0)
          val asking = Future(shutdown.cancel())
          val ending = Future(if round % 2 == 0 then ends.complete(Success(round)))
          val got = Try:
            shutdown.interrupts:
              try if round % 3 == 0 then round else ends.asFuture.await
              finally unwound.incrementAndGet()
          asking.await
          ending.await
          got match
            case Success(Some(value)) => assertEquals((value, unwound.get()), (round, 1))
            case Success(None)        => assert(unwound.get() <= 1, s"$round: unwound ${unwound.get()} times")
            case Failure(e)           => fail(s"round $round failed", e)
  }

  test("whoever joins is told when it is cancelled, at once if it was, and may give up waiting") {
    Async.fromSync:
      each:
        val signal = CancelSignal()
        val left = Future(signal.join())
        val told = Future { signal.join(); signal.isCancelled }
        left.cancel()
        val gaveUp = left.awaitResult
        assert(gaveUp.isFailure, s"$gaveUp")
        assert(!signal.isCancelled)
        signal.cancel()
        val cancelled = told.await
        assert(cancelled)
        signal.join()
  }
