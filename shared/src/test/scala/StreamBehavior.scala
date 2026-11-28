import gears.async.Async
import gears.async.AsyncOperations.sleep
import gears.async.Future
import gears.async.default.given
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.withTimeoutOption

import java.util.concurrent.atomic.AtomicInteger

import concurrent.duration.DurationInt

class StreamBehavior extends munit.FunSuite {

  private def of[A](xs: A*): Stream[A] = Stream.withEmitter[A](sink => xs.foreach(sink.emit))

  test("map and flatMap emit in order") {
    Async.fromSync:
      val out = of(1, 2, 3).map(_ * 10).flatMap(x => of(x, x + 1)).runToList
      assertEquals(out, List(10, 11, 20, 21, 30, 31))
  }

  test("flatMap releases a resource stream once downstream has taken its value") {
    Async.fromSync:
      var log = List.empty[String]
      def res(n: Int) = Resource.bracket { log :+= s"open $n"; n }(_ => log :+= s"close $n")
      val out = of(1, 2).flatMap(n => Stream.resource(res(n))).map { n => log :+= s"use $n"; n }.runToList
      assertEquals(out, List(1, 2))
      assertEquals(log, List("open 1", "use 1", "close 1", "open 2", "use 2", "close 2"))
  }

  test("a terminal run closes the stream, when it fails too") {
    Async.fromSync:
      var closed = 0
      val res = Resource.bracket(1)(_ => closed += 1)
      Stream.resource(res).runDrain
      assertEquals(closed, 1)
      val failure = intercept[IllegalStateException]:
        Stream.resource(res).map(_ => throw new IllegalStateException("boom")).runDrain
      assertEquals(failure.getMessage, "boom")
      assertEquals(closed, 2)
  }

  test("a resource stream run by several runners at once gives each its own acquisition") {
    Async.fromSync:
      val opened = AtomicInteger(0)
      val closed = AtomicInteger(0)
      val res = Resource.bracket(opened.incrementAndGet())(_ => closed.incrementAndGet())
      val stream = Stream.resource(res).map { n => sleep(50); n } // every run holds its value while the others open
      val runs = (1 to 4).map(_ => Future(stream.runToList))
      assertEquals(runs.toList.flatMap(_.await).sorted, List(1, 2, 3, 4))
      assertEquals(closed.get(), 4)
      assertEquals(stream.runToList, List(5))
      assertEquals(closed.get(), 5)
  }

  test("flatMap's inner failure is the runner's") {
    Async.fromSync:
      val failure = intercept[IllegalStateException]:
        of(1, 2).flatMap(n => of(n).map(_ => throw new IllegalStateException(s"boom $n"))).runDrain
      assertEquals(failure.getMessage, "boom 1")
  }

  test("parEvalMap emits in completion order") {
    Async.fromSync:
      val out = of(300, 100, 200).parEvalMap(3) { ms => sleep(ms); ms }.runToList
      assertEquals(out, List(100, 200, 300))
  }

  test("parEvalMap runs no more than its parallelism at once, and emits serially") {
    Async.fromSync:
      val running = AtomicInteger(0)
      val most = AtomicInteger(0)
      val emitting = AtomicInteger(0)
      var overlapped = false
      val out = of((1 to 12)*)
        .parEvalMap(3) { n =>
          most.accumulateAndGet(running.incrementAndGet(), math.max)
          sleep(30)
          running.decrementAndGet()
          n
        }
        .map { n =>
          if emitting.incrementAndGet() > 1 then overlapped = true
          Thread.sleep(2)
          emitting.decrementAndGet()
          n
        }
        .runToList
      assertEquals(out.sorted, (1 to 12).toList)
      assertEquals(most.get(), 3)
      assert(!overlapped)
  }

  test("parEvalMap's failure fails the stream at once, though upstream is waiting") {
    Async.fromSync:
      var cancelled = false
      val upstream = Stream.withEmitter[Int] { sink =>
        sink.emit(1)
        try sleep(60_000) // upstream has nothing more for a long time
        catch
          case e: Throwable =>
            cancelled = true
            throw e
      }
      val result = withTimeoutOption(5.seconds):
        intercept[IllegalStateException]:
          upstream.parEvalMap(2)(_ => throw new IllegalStateException("boom")).runDrain
      assertEquals(result.map(_.getMessage), Some("boom"))
      assert(cancelled)
  }

  test("runToChannel closes its channel when the stream ends") {
    Async.fromSync:
      val ch = of(1, 2).runToChannel
      assertEquals(ch.read(), Right(1))
      assertEquals(ch.read(), Right(2))
      assert(ch.read().isLeft)
  }
}
