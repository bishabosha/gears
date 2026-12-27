import gears.async.AsyncOperations.*
import gears.async.Future.Promise
import gears.async.default.given
import gears.async.{Async, Future, Listener}

import scala.util.Success

import concurrent.duration.DurationInt

class SchedulerBehavior extends munit.FunSuite {
  test("a sleep does not end before its time has passed, by the clock that measures it") {
    Async.fromSync:
      // Short waits, many times: a timer that counts on a coarser clock ends some of them early.
      for round <- 1 to 150 do
        val millis = 1 + round % 4
        val start = System.nanoTime()
        sleep(millis)
        val took = System.nanoTime() - start
        assert(took >= millis * 1_000_000L, s"a sleep of $millis ms ended after $took ns")
  }

  test("schedule cancellation works") {
    Async.fromSync:
      var bodyRan = false
      val cancellable = Async.current.scheduler.schedule(1.seconds, () => bodyRan = true)

      // cancel immediately
      cancellable.cancel()

      sleep(1000)
      assert(!bodyRan)
  }

  test("schedule cancellation doesn't abort inner code") {
    Async.fromSync:
      var bodyRan = false
      val fut = Promise[Unit]()
      val cancellable = Async.current.scheduler.schedule(
        50.milliseconds,
        () =>
          fut.complete(Success(()))
          Async.fromSync:
            sleep(500)
            bodyRan = true
      )

      // cancel after body started running
      fut.await
      cancellable.cancel()

      sleep(1000)

      assert(bodyRan)
  }

  test("execute works") {
    Async.fromSync:
      val fut = Promise[Int]()

      Async.current.scheduler.execute: () =>
        fut.complete(Success(10))

      assertEquals(fut.await, 10)
  }
}
