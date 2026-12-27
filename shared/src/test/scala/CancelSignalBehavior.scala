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
        val shutdown = CancelSource()
        assertEquals(shutdown.signal.interrupts(1 + 1), Some(2))
        val failed = Try(shutdown.signal.interrupts[Int](throw new IllegalStateException("its own")))
        assert(failed.failed.toOption.exists(_.isInstanceOf[IllegalStateException]), s"$failed")
        val later = Future.Promise[Int]()
        val waited = Future(shutdown.signal.interrupts(later.asFuture.await))
        later.complete(Success(3))
        val got = waited.await
        assertEquals(got, Some(3))
        assert(!shutdown.signal.isCancelled)
  }

  test("what waits is stopped where it waits, has unwound when that is known, and nothing is begun after") {
    Async.fromSync:
      each:
        val shutdown = CancelSource()
        val waiting = Future.Promise[Unit]()
        val unwound = AtomicInteger(0)
        val asking = Future:
          waiting.asFuture.await
          shutdown.cancel()
          shutdown.cancel() // as often as it likes
        val stopped = shutdown.signal.interrupts[Int]:
          try
            waiting.complete(Success(()))
            never()
          finally unwound.incrementAndGet()
        assertEquals((stopped, unwound.get()), (None, 1))
        asking.await
        val after = shutdown.signal.interrupts(unwound.incrementAndGet())
        assertEquals((after, unwound.get()), (None, 1))
        // Whoever called it is not stopped: it waits as before.
        val still = Future(4).await
        assertEquals(still, 4)
  }

  test("what the body spawned is stopped with it, and waited for") {
    Async.fromSync:
      each:
        val shutdown = CancelSource()
        val waiting = Future.Promise[Unit]()
        val unwound = AtomicInteger(0)
        val asking = Future:
          waiting.asFuture.await
          shutdown.cancel()
        val stopped = shutdown.signal.interrupts[Int]:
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
        val first = CancelSource()
        val returned = first.signal.interrupts { first.cancel(); 5 }
        assertEquals(returned, Some(5))
        val second = CancelSource()
        val kept = second.signal.interrupts:
          second.cancel()
          try never()
          catch case _: CancellationException => 7
        assertEquals(kept, Some(7))
        val third = CancelSource()
        val failed = Try:
          third.signal.interrupts[Int]:
            third.cancel()
            try never()
            catch case _: CancellationException => throw new IllegalStateException("on its way out")
        assert(failed.failed.toOption.exists(_.isInstanceOf[IllegalStateException]), s"$failed")
        val fourth = CancelSource()
        val stopped = fourth.signal.interrupts[Int] { fourth.cancel(); never() }
        assertEquals(stopped, None)
  }

  test("a caller that is cancelled is cancelled, whether or not the stop was asked for as well") {
    Async.fromSync:
      // 0: cancelled alone. 1: cancelled, then asked to stop. 2: asked to stop, then cancelled.
      for order <- 0 to 2 do
        val shutdown = CancelSource()
        val waiting, caught, gate = Future.Promise[Unit]()
        val outcome = AtomicReference[Try[Option[Int]] | Null](null)
        val run = Future:
          outcome.set(Try {
            shutdown.signal.interrupts[Int]:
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
        val outer, inner = CancelSource()
        val within = outer.signal.interrupts(inner.signal.interrupts[Int] { inner.cancel(); never() })
        assertEquals(within, Some(None))
        assert(!outer.signal.isCancelled)
        val around = CancelSource()
        val left = AtomicInteger(0)
        val all = around.signal.interrupts:
          val got = CancelSource().signal.interrupts[Int] { around.cancel(); never() }
          left.incrementAndGet() // not reached: the one within was cancelled, not stopped
          got
        assertEquals((all, left.get()), (None, 0))
  }

  test("a request that comes as the body begins, waits or ends is a value or none, and never a failure") {
    Async.fromSync:
      each:
        for round <- 1 to 1000 do
          val shutdown = CancelSource()
          val ends = Future.Promise[Int]()
          val unwound = AtomicInteger(0)
          val asking = Future(shutdown.cancel())
          val ending = Future(if round % 2 == 0 then ends.complete(Success(round)))
          val got = Try:
            shutdown.signal.interrupts:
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
        val signal = CancelSource()
        val left = Future(signal.signal.join())
        val told = Future { signal.signal.join(); signal.signal.isCancelled }
        left.cancel()
        val gaveUp = left.awaitResult
        assert(gaveUp.isFailure, s"$gaveUp")
        assert(!signal.signal.isCancelled)
        signal.cancel()
        val cancelled = told.await
        assert(cancelled)
        signal.signal.join()
  }

  test("who has only the signal cannot cancel it") {
    val errors = compileErrors("gears.async.CancelSource().signal.cancel()")
    assert(errors.contains("cancel is not a member"), errors)
  }

  test("a signal that is never cancelled runs what it is given, and is left with its caller's cancellation") {
    Async.fromSync:
      each:
        val value = CancelSignal.never.interrupts(Async.group(Future(6).await))
        assertEquals(value, Some(6))
        val waiting = Future.Promise[Unit]()
        val stopped = Future(CancelSignal.never.interrupts { waiting.complete(Success(())); never() })
        val joined = Future(CancelSignal.never.join())
        waiting.asFuture.await
        stopped.cancel()
        joined.cancel()
        val results = (stopped.awaitResult, joined.awaitResult)
        assert(results._1.isFailure && results._2.isFailure, s"$results")
        assert(!CancelSignal.never.isCancelled)
  }
