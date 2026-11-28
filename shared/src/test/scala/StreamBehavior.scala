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

  test("parEvalMap keeps what an element needs until it is done with it") {
    Async.fromSync:
      val open = AtomicInteger(0)
      val closed = AtomicInteger(0)
      val mostOpen = AtomicInteger(0)
      def res(n: Int) = Resource.bracket { mostOpen.accumulateAndGet(open.incrementAndGet(), math.max); n } { _ =>
        open.decrementAndGet()
        closed.incrementAndGet()
      }
      var seenClosed = false
      val out = of(1, 2, 3, 4)
        .flatMap(n => Stream.resource(res(n)))
        .parEvalMap(2) { n =>
          val before = closed.get()
          sleep(50)
          // No resource was released while two were in use, so neither of them was.
          if open.get() < 1 then seenClosed = true
          (n, before)
        }
        .runToList
      assertEquals(out.map(_._1).sorted, List(1, 2, 3, 4))
      assert(!seenClosed)
      // Two being worked on, and one acquired by the resource stream that waits for its turn: backpressure comes
      // after the acquisition.
      assertEquals(mostOpen.get(), 3)
      assertEquals(closed.get(), 4)
      assertEquals(open.get(), 0)
  }

  test("a resource is open for as long as the work on its value lasts, and no longer") {
    Async.fromSync:
      var log = Vector.empty[String]
      def note(s: String) = synchronized { log :+= s }
      val res = Resource.bracket { note("open"); 1 }(_ => note("close"))
      Stream.resource(res).parEvalMap(1) { n => sleep(50); note("worked"); n }.map(n => note("taken")).runDrain
      assertEquals(log, Vector("open", "worked", "taken", "close"))
  }

  test("parJoin runs the inner streams at once and emits serially") {
    Async.fromSync:
      val out = of(300, 100, 200).map(ms => Stream.withEmitter[Int] { sink => sleep(ms); sink.emit(ms); sink.emit(ms + 1) }).parJoin(3).runToList
      assertEquals(out, List(100, 101, 200, 201, 300, 301))
  }

  test("parJoin keeps what a stream needs until the stream has ended") {
    Async.fromSync:
      var log = Vector.empty[String]
      def note(s: String) = synchronized { log :+= s }
      def res(n: Int) = Resource.bracket { note(s"open $n"); n }(_ => note(s"close $n"))
      val out = of(1)
        .flatMap(n => Stream.resource(res(n)))
        .map(n => Stream.withEmitter[Int] { sink => sleep(50); note(s"emit $n"); sink.emit(n) })
        .parJoin(2)
        .runToList
      assertEquals(out, List(1))
      assertEquals(log, Vector("open 1", "emit 1", "close 1"))
  }

  test("a failure in parJoin releases what was acquired") {
    Async.fromSync:
      val closed = AtomicInteger(0)
      val res = Resource.bracket(1)(_ => closed.incrementAndGet())
      val failure = intercept[IllegalStateException]:
        Stream.resource(res).map(_ => Stream.withEmitter[Int](_ => throw new IllegalStateException("boom"))).parJoin(2).runDrain
      assertEquals(failure.getMessage, "boom")
      assertEquals(closed.get(), 1)
  }

  test("after a failure parEvalMap begins no more work and emits nothing more") {
    Async.fromSync:
      val begun = AtomicInteger(0)
      val taken = AtomicInteger(0)
      // Upstream does not suspend between elements, so it is not stopped by cancellation alone.
      val failure = intercept[IllegalStateException]:
        of((1 to 1000)*)
          .parEvalMap(1) { n =>
            begun.incrementAndGet()
            if n == 3 then throw new IllegalStateException("boom")
            n
          }
          .map(_ => taken.incrementAndGet())
          .runDrain
      assertEquals(failure.getMessage, "boom")
      assertEquals(begun.get(), 3)
      assertEquals(taken.get(), 2)
  }

  test("runToChannel keeps what an element needs until its reader reads again") {
    Async.fromSync:
      val closed = AtomicInteger(0)
      def res(n: Int) = Resource.bracket(n)(_ => closed.incrementAndGet())
      val ch = of(1, 2).flatMap(n => Stream.resource(res(n))).runToChannel
      assertEquals(ch.read(), Right(1))
      sleep(50) // the reader has the first element: the stream has had time to go on, and must not have
      assertEquals(closed.get(), 0)
      assertEquals(ch.read(), Right(2))
      sleep(50)
      assertEquals(closed.get(), 1)
      assert(ch.read().isLeft)
      sleep(50)
      assertEquals(closed.get(), 2)
      assert(ch.read().isLeft)
  }

  test("runToChannel releases what its reader has when the reader's group ends") {
    Async.fromSync:
      val closed = AtomicInteger(0)
      val res = Resource.bracket(1)(_ => closed.incrementAndGet())
      Async.group:
        val ch = Stream.resource(res).runToChannel
        assertEquals(ch.read(), Right(1))
        assertEquals(closed.get(), 0)
      assertEquals(closed.get(), 1)
  }

  test("take stops upstream once it has what it wants, and releases what upstream acquired") {
    Async.fromSync:
      var emitted = 0
      var closed = 0
      val endless = Stream
        .resource(Resource.bracket(0)(_ => closed += 1))
        .flatMap(_ => Stream.withEmitter[Int] { sink => while true do { emitted += 1; sink.emit(emitted) } })
      assertEquals(endless.take(3).runToList, List(1, 2, 3))
      assertEquals(emitted, 3)
      assertEquals(closed, 1)
      assertEquals(endless.take(0).runToList, Nil)
      assertEquals(closed, 1) // nothing run, nothing acquired
  }

  test("take stops a parallel upstream") {
    Async.fromSync:
      val endless = Stream.withEmitter[Int] { sink => var n = 0; while true do { n += 1; sink.emit(n) } }
      val out = withTimeoutOption(5.seconds)(endless.parEvalMap(2)(n => n).take(4).runToList)
      assertEquals(out.map(_.size), Some(4))
  }

  test("an inner take stops its own stream only") {
    Async.fromSync:
      val out = of(1, 2, 3).flatMap(n => of(n, n * 10, n * 100).take(2)).take(5).runToList
      assertEquals(out, List(1, 10, 2, 20, 3))
  }

  test("transform reads when it wants and emits what it makes, anew for each run") {
    Async.fromSync:
      // Words from pieces cut anywhere.
      val words = of("ab", "c d", "e", "f gh").transform[String] { (pieces, out) =>
        var pending = ""
        pieces.foreach { piece =>
          val parts = (pending + piece).split(" ", -1)
          parts.init.foreach(out.emit)
          pending = parts.last
        }
        if pending.nonEmpty then out.emit(pending)
      }
      assertEquals(words.runToList, List("abc", "def", "gh"))
      assertEquals(words.runToList, List("abc", "def", "gh"))
  }

  test("transform that returns early stops upstream, and releases what it acquired") {
    Async.fromSync:
      var closed = 0
      val endless = Stream
        .resource(Resource.bracket(0)(_ => closed += 1))
        .flatMap(_ => Stream.withEmitter[Int] { sink => var n = 0; while true do { n += 1; sink.emit(n) } })
      val firstTwo = endless.transform[Int] { (in, out) =>
        out.emit(in.read().get + in.read().get)
      }
      assertEquals(firstTwo.runToList, List(3))
      assertEquals(closed, 1)
  }

  test("transform reads a stream that is read from somewhere directly: on its own thread, and no further than asked") {
    Async.fromSync:
      var asked = 0
      var askedOn = List.empty[Thread]
      val source = Stream.untilNull[String] {
        asked += 1
        askedOn :+= Thread.currentThread()
        if asked <= 5 then asked.toString else null
      }
      var bodyOn: Thread | Null = null
      val firstTwo = source.transform[String] { (in, out) =>
        bodyOn = Thread.currentThread()
        out.emit(in.read().get + in.readOrNull())
      }
      assertEquals(firstTwo.runToList, List("12"))
      assertEquals(asked, 2) // a stream run in a future of its own would have been asked for a third
      assert(askedOn.forall(_ eq bodyOn))
      // Read to its end, and past it: the end is not asked for twice.
      asked = 0
      var ends = 0
      val all = source.transform[String] { (in, out) =>
        in.foreach(out.emit)
        if in.read().isEmpty && in.readOrNull() == null then ends += 1
      }
      assertEquals(all.runToList, List("1", "2", "3", "4", "5"))
      assertEquals(asked, 6)
      assertEquals(ends, 1)
      // As a stream it is what it was.
      asked = 0
      assertEquals(source.map(_.toInt).take(3).runToList, List(1, 2, 3))
  }

  test("transform's direct read throws what the read threw") {
    Async.fromSync:
      var asked = 0
      val failing = Stream.untilNull[String] { asked += 1; if asked == 1 then "a" else throw new IllegalStateException("read") }
      var seen = List.empty[String]
      val e = intercept[IllegalStateException]:
        failing.transform[String]((in, out) => in.foreach(x => seen :+= x)).runDrain
      assertEquals(e.getMessage, "read")
      assertEquals(seen, List("a"))
  }

  test("transform's read throws upstream's failure, and its body's failure is the stream's") {
    Async.fromSync:
      val failing = Stream.withEmitter[Int] { sink => sink.emit(1); throw new IllegalStateException("up") }
      var seen = List.empty[Int]
      val up = intercept[IllegalStateException]:
        failing.transform[Int]((in, out) => in.foreach(n => seen :+= n)).runDrain
      assertEquals(up.getMessage, "up")
      assertEquals(seen, List(1))
      val body = intercept[IllegalStateException]:
        of(1, 2).transform[Int]((in, out) => throw new IllegalStateException("body")).runDrain
      assertEquals(body.getMessage, "body")
  }

  test("foreach performs and emits nothing; through applies a pipe") {
    Async.fromSync:
      var seen = List.empty[Int]
      val out = of(1, 2, 3).through(_.map(_ * 2)).foreach(n => seen :+= n).runToList
      assertEquals(out, Nil)
      assertEquals(seen, List(2, 4, 6))
      assertEquals(Stream(1, 2).runToList ++ Stream.empty.runToList, List(1, 2))
  }

  test("handleErrorWith goes on with the handler's stream after upstream's failure") {
    Async.fromSync:
      val failing = Stream.withEmitter[Int] { sink => sink.emit(1); throw new IllegalStateException("boom") }
      val out = failing.handleErrorWith(e => of(-1, e.getMessage.length)).runToList
      assertEquals(out, List(1, -1, 4))
      val inPar = of(1, 2).parEvalMap(2)(_ => throw new IllegalStateException("boom")).handleErrorWith(_ => of(0)).runToList
      assertEquals(inPar, List(0))
  }

  test("handleErrorWith leaves downstream's failure, and a take's stop, alone") {
    Async.fromSync:
      var handled = false
      val failure = intercept[IllegalStateException]:
        of(1, 2).handleErrorWith { _ => handled = true; of(0) }.map(_ => throw new IllegalStateException("down")).runDrain
      assertEquals(failure.getMessage, "down")
      val out = of(1, 2, 3).handleErrorWith { _ => handled = true; of(0) }.take(1).runToList
      assertEquals(out, List(1))
      assert(!handled)
  }

  test("runToChannel closes its channel when the stream ends") {
    Async.fromSync:
      val ch = of(1, 2).runToChannel
      assertEquals(ch.read(), Right(1))
      assertEquals(ch.read(), Right(2))
      assert(ch.read().isLeft)
  }
}
