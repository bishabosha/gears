import gears.async.Async
import gears.async.AsyncOperations
import gears.async.AsyncOperations.sleep
import gears.async.Future
import gears.async.Semaphore
import gears.async.default.given
import gears.async.withTimeoutOption

import java.util.concurrent.atomic.AtomicInteger

import concurrent.duration.DurationInt

class SemaphoreBehavior extends munit.FunSuite {

  test("single threaded semaphore") {
    Async.fromSync:
      val sem = Semaphore(2)
      sem.acquire().release()
      sem.acquire()
      sem.acquire()
  }

  test("single threaded semaphore blocked") {
    Async.fromSync:
      val sem = Semaphore(2)
      val guard = sem.acquire()
      sem.acquire()
      val res = withTimeoutOption(100.millis)(sem.acquire())
      assertEquals(res, None)
      guard.release()
      sem.acquire()
  }

  test("withPermit holds a grant for as long as its body, and returns it also if that fails") {
    Async.fromSync:
      val sem = Semaphore(1)
      val inside = sem.withPermit(sem.poll().isDefined)
      assertEquals(inside, false)
      intercept[IllegalStateException](sem.withPermit(throw new IllegalStateException("failed")))
      assertEquals(sem.withPermit(1), 1)
  }

  test("joinAll waits until every grant is back, and takes none") {
    Async.fromSync:
      val sem = Semaphore(2)
      sem.joinAll() // none is out
      val (first, second) = (sem.acquire(), sem.acquire())
      val joined = Future(sem.joinAll())
      first.release()
      sleep(50)
      val early = joined.poll()
      assertEquals(early, None) // one is out still
      second.release()
      joined.await
      sem.acquire()
      val left = sem.poll()
      assert(left.isDefined) // both are there to take
  }

  test("joinAll waits for the holder of a lock, for each of three, and for none where there is no grant") {
    Async.fromSync:
      Semaphore(0).joinAll()
      for count <- List(1, 3) do
        val sem = Semaphore(count)
        val out = List.fill(count)(sem.acquire())
        val joined = Future(sem.joinAll())
        out.tail.foreach(_.release())
        sleep(50)
        val early = joined.poll()
        assertEquals(early, None, s"of $count")
        out.head.release()
        joined.await
        val back = List.fill(count)(sem.poll())
        assert(back.forall(_.isDefined), s"of $count: $back")
  }

  test("joinAll that is cancelled while it waits has taken no grant") {
    Async.fromSync:
      val sem = Semaphore(2)
      val out = sem.acquire()
      val joined = Future(sem.joinAll())
      sleep(50) // it has one, and waits for the other
      joined.cancel()
      val outcome = joined.awaitResult
      assert(outcome.isFailure)
      val left = sem.poll()
      assert(left.isDefined) // the one it had is back
      out.release()
  }

  test("binary semaphore") {
    Async.fromSync:
      val sem = Semaphore(1)
      var count = 0

      Seq
        .fill(100)(Future {
          for i <- 0 until 1_000 do
            scala.util.Using(sem.acquire()): _ =>
              count += 1
        })
        .awaitAll
      assertEquals(count, 100_000)
  }

  test("no release high-numbered semaphore") {
    Async.fromSync:
      val futs =
        Async.group:
          val sem = Semaphore(100)
          val count = AtomicInteger()

          val futs = Seq.fill(1_000)(Future {
            sem.acquire()
            count.incrementAndGet()
          })

          while count.get() < 100 do AsyncOperations.`yield`()
          sleep(100)
          assertEquals(count.get(), 100)
          futs
      val (succ, fail) = futs.partition(f => f.poll().get.isSuccess)
      assertEquals(succ.size, 100)
      assertEquals(fail.size, 900)
  }

}
