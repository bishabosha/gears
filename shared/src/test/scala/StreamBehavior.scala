import gears.async.Async
import gears.async.AsyncOperations.sleep
import gears.async.Future
import gears.async.default.given
import gears.async.streams.ByteChunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.Text
import gears.async.withTimeoutOption

import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicInteger
import scala.util.Failure
import scala.util.Success
import scala.util.Try

import concurrent.duration.DurationInt

class StreamBehavior extends munit.FunSuite {

  private def of[A](xs: A*): Stream[A] = Stream.withEmitter[A](sink => xs.foreach(sink(_)))

  /** The stream of the one value of `r`, which is used for as long as downstream takes to take it: until its emit
    * returns.
    */
  private def holding[A](open: (Scope, Async) ?=> A): Stream[A] = Stream.withEmitter[A](emit => Scope(emit(open)))

  test("map and flatMap emit in order") {
    Async.fromSync:
      val out = of(1, 2, 3).map(_ * 10).flatMap(x => of(x, x + 1)).runToList
      assertEquals(out, List(10, 11, 20, 21, 30, 31))
  }

  test("flatMap releases a resource stream once downstream has taken its value") {
    Async.fromSync:
      var log = List.empty[String]
      def res(n: Int)(using Scope, Async) = Scope.bracket { log :+= s"open $n"; n }(_ => log :+= s"close $n")
      val out =
        of(1, 2).flatMap(n => holding(res(n))).map { n => log :+= s"use $n"; n }.runToList
      assertEquals(out, List(1, 2))
      assertEquals(log, List("open 1", "use 1", "close 1", "open 2", "use 2", "close 2"))
  }

  test("a terminal run closes the stream, when it fails too") {
    Async.fromSync:
      var closed = 0
      def res(using Scope, Async) = Scope.bracket(1)(_ => closed += 1)
      holding(res).foreachDrop
      assertEquals(closed, 1)
      val failure = intercept[IllegalStateException]:
        holding(res).map(_ => throw new IllegalStateException("boom")).foreachDrop
      assertEquals(failure.getMessage, "boom")
      assertEquals(closed, 2)
  }

  test("a resource stream run by several runners at once gives each its own acquisition") {
    Async.fromSync:
      val opened = AtomicInteger(0)
      val closed = AtomicInteger(0)
      def res(using Scope, Async) = Scope.bracket(opened.incrementAndGet())(_ => closed.incrementAndGet())
      val stream =
        holding(res).map { n =>
          sleep(50); n
        } // every run holds its value while the others open
      val runs = (1 to 4).map(_ => Future(stream.runToList))
      assertEquals(runs.toList.flatMap(_.await).sorted, List(1, 2, 3, 4))
      assertEquals(closed.get(), 4)
      assertEquals(stream.runToList, List(5))
      assertEquals(closed.get(), 5)
  }

  test("flatMap's inner failure is the runner's") {
    Async.fromSync:
      val failure = intercept[IllegalStateException]:
        of(1, 2).flatMap(n => of(n).map(_ => throw new IllegalStateException(s"boom $n"))).foreachDrop
      assertEquals(failure.getMessage, "boom 1")
  }

  test("parEvalMapUnordered emits in completion order") {
    Async.fromSync:
      val out = of(300, 100, 200).parEvalMapUnordered(3) { ms => sleep(ms); ms }.runToList
      assertEquals(out, List(100, 200, 300))
  }

  test("parEvalMap emits in the order of its elements, though they complete in another") {
    Async.fromSync:
      val running = AtomicInteger(0)
      val most = AtomicInteger(0)
      var completed = Vector.empty[Int]
      val out = of(300, 100, 200)
        .parEvalMap(3) { ms =>
          most.accumulateAndGet(running.incrementAndGet(), math.max)
          sleep(ms)
          synchronized { completed :+= ms }
          running.decrementAndGet()
          ms
        }
        .runToList
      assertEquals(out, List(300, 100, 200))
      assertEquals(completed, Vector(100, 200, 300))
      assertEquals(most.get(), 3) // all at once
  }

  test("parEvalMap runs no further ahead of downstream than its parallelism") {
    Async.fromSync:
      val begun = AtomicInteger(0)
      var ahead = 0
      val out = of((1 to 12)*)
        .parEvalMap(3) { n => begun.incrementAndGet(); n }
        .map { n =>
          sleep(20) // downstream is slow: what has begun and is not yet taken is waiting for it
          ahead = math.max(ahead, begun.get() - n)
          n
        }
        .runToList
      assertEquals(out, (1 to 12).toList)
      // Three under way, this one among them, and the one upstream has ready for the next permit.
      assert(ahead <= 3, s"$ahead elements were begun ahead of the one being taken")
  }

  test("parEvalMap's failure fails the stream at once, and nothing of a later element is emitted") {
    Async.fromSync:
      val taken = AtomicInteger(0)
      val result = withTimeoutOption(5.seconds):
        intercept[IllegalStateException]:
          of(1, 2, 3)
            .parEvalMap(3) { n =>
              if n == 1 then sleep(60_000) // the first is still under way when the second fails
              if n == 2 then throw new IllegalStateException("boom")
              n // the third is ready at once, and waits for the second
            }
            .map(_ => taken.incrementAndGet())
            .foreachDrop
      assertEquals(result.map(_.getMessage), Some("boom"))
      assertEquals(taken.get(), 0)
  }

  test("take ends an endless parEvalMap with the first elements, in order") {
    Async.fromSync:
      val endless = Stream.withEmitter[Int] { sink =>
        var n = 0
        while true do
          sink(n)
          n += 1
      }
      val out = withTimeoutOption(5.seconds)(endless.parEvalMap(4) { n => sleep((4 - n % 4) * 5); n }.take(6).runToList)
      assertEquals(out, Some(List(0, 1, 2, 3, 4, 5)))
  }

  test("raceJoin goes on with the first stream to emit, and cancels the others as it does") {
    Async.fromSync:
      var log = Vector.empty[String]
      def note(s: String) = synchronized { log :+= s }
      def racer(n: Int, wait: Int) =
        holding(Scope.bracket { note(s"open $n"); n }(_ => note(s"close $n")))
          .map { n =>
            sleep(wait)
            n
          }
      val out = of(racer(1, 60_000), racer(2, 50), racer(3, 60_000))
        .raceJoin(3)
        .flatMap(n => of(n, n * 10))
        .map { n =>
          sleep(100) // the winner is still being used: the others have been let go by now
          note(s"used $n")
          n
        }
        .runToList
      assertEquals(out, List(2, 20))
      assertEquals(log.takeWhile(_.startsWith("open")).sorted, Vector("open 1", "open 2", "open 3"))
      // The losers' resources are released before the winner's use is over, and the winner's after it.
      val after = log.dropWhile(_.startsWith("open"))
      assertEquals(after.take(2).sorted, Vector("close 1", "close 3"))
      assertEquals(after.drop(2), Vector("used 2", "used 20", "close 2"))
  }

  test("raceJoin begins no stream once one has emitted, and no more at once than its parallelism") {
    Async.fromSync:
      val begun = AtomicInteger(0)
      def racer(n: Int) = Stream.withEmitter[Int] { emit =>
        begun.incrementAndGet()
        sleep(if n == 2 then 50 else 60_000)
        emit(n)
      }
      val out = withTimeoutOption(5.seconds)(of((1 to 10).map(racer)*).raceJoin(3).runToList)
      assertEquals(out, Some(List(2)))
      assertEquals(begun.get(), 3)
  }

  test("raceJoin is empty when every stream ends with nothing, each making room for the next") {
    Async.fromSync:
      val begun = AtomicInteger(0)
      def nothing = Stream.withEmitter[Int] { _ => begun.incrementAndGet(); sleep(10) }
      assertEquals(of(nothing, nothing, nothing, nothing).raceJoin(2).runToList, Nil)
      assertEquals(begun.get(), 4)
  }

  test("raceJoin fails as a stream that fails before any has emitted, unless the stream handles it") {
    Async.fromSync:
      def failing = Stream.withEmitter[Int] { _ => sleep(20); throw new IllegalStateException("boom") }
      def slow = Stream.withEmitter[Int] { emit => sleep(200); emit(7) }
      val failure = withTimeoutOption(5.seconds):
        intercept[IllegalStateException](of(failing, slow).raceJoin(2).runToList)
      assertEquals(failure.map(_.getMessage), Some("boom"))
      // Handled, it has only ended with nothing: the other goes on.
      assertEquals(of(failing.handleErrorWith(_ => Stream.empty), slow).raceJoin(2).runToList, List(7))
  }

  test("raceJoin fails as its winner does, and ends where downstream wants no more") {
    Async.fromSync:
      def failing = Stream.withEmitter[Int] { emit => emit(1); throw new IllegalStateException("boom") }
      def slow = Stream.withEmitter[Int] { emit => sleep(60_000); emit(7) }
      var seen = Vector.empty[Int]
      val failure = withTimeoutOption(5.seconds):
        intercept[IllegalStateException](of(failing, slow).raceJoin(2).map(n => seen :+= n).foreachDrop)
      assertEquals(failure.map(_.getMessage), Some("boom"))
      assertEquals(seen, Vector(1))
      val endless = Stream.withEmitter[Int] { emit =>
        var n = 0
        while true do
          emit(n)
          n += 1
      }
      assertEquals(withTimeoutOption(5.seconds)(of(endless, slow).raceJoin(2).take(3).runToList), Some(List(0, 1, 2)))
  }

  test("toChannel sends each element, waits for room, and closes the channel, whose reader has all of them") {
    Async.fromSync:
      val ch = gears.async.BufferedChannel[Int](2)
      val sent = AtomicInteger(0)
      val out = Stream
        .fromChannel(ch)
        .map { n => sleep(20); (n, sent.get()) }
        .concurrently(of((1 to 10)*).map { n => sent.incrementAndGet(); n }.through(Stream.toChannel(ch)))
        .runToList
      // All of them, in order, though the sender had ended long before the last was read.
      assertEquals(out.map(_._1), (1 to 10).toList)
      // Two in the channel, one being read, and one that waits for room.
      assert(out.forall((n, sentBy) => sentBy - n <= 3), s"the sender ran ahead of the channel's room: $out")
  }

  test("fromChannel fails where the channel is cancelled before it was read to its end, and not after") {
    Async.fromSync:
      val cut = gears.async.BufferedChannel[Int](2)
      of(1, 2).through(Stream.toChannel(cut)).foreachDrop
      var read = List.empty[Int]
      intercept[gears.async.ChannelCancelledException]:
        Stream.fromChannel(cut).foreach { n =>
          read ::= n
          cut.cancel()
        }
      assertEquals(read, List(1))

      val whole = gears.async.BufferedChannel[Int](2)
      of(1, 2).through(Stream.toChannel(whole)).foreachDrop
      assertEquals(Stream.fromChannel(whole).runToList, List(1, 2))
      whole.cancel()
      assertEquals(Stream.fromChannel(whole).runToList, Nil)
  }

  test("toChannel fails the channel when its stream fails, and its reader has what was sent and then the failure") {
    Async.fromSync:
      val ch = gears.async.BufferedChannel[Int](2)
      val failing = Stream.withEmitter[Int] { emit => emit(1); throw new IllegalStateException("boom") }
      val failure = intercept[IllegalStateException](failing.through(Stream.toChannel(ch)).foreachDrop)
      assertEquals(failure.getMessage, "boom")
      var read = List.empty[Int]
      val told = intercept[IllegalStateException](Stream.fromChannel(ch).foreach(n => read ::= n))
      assertEquals(read, List(1))
      assert(told eq failure)
  }

  test("a stream and the one that feeds its channel, run together, fail with the one failure") {
    Async.fromSync:
      val ch = gears.async.SyncChannel[Int]()
      val failing = Stream.withEmitter[Int] { emit => emit(1); throw new IllegalStateException("boom") }
      val together = Stream.fromChannel(ch).concurrently(failing.through(Stream.toChannel(ch)))
      assertEquals(intercept[IllegalStateException](together.runToList).getMessage, "boom")
  }

  test("a stream that is cancelled as it is sent to a channel fails its reader, which is not cancelled") {
    Async.fromSync:
      val ch = gears.async.BufferedChannel[Int](2)
      val sent = Future.Promise[Unit]()
      val endless = Stream.withEmitter[Int] { emit =>
        emit(1)
        sent.complete(Success(()))
        Future.Promise[Unit]().asFuture.await
      }
      val sending = Future(endless.through(Stream.toChannel(ch)).foreachDrop)
      sent.asFuture.await
      sending.cancel()
      var read = List.empty[Int]
      intercept[gears.async.ChannelCancelledException](Stream.fromChannel(ch).foreach(n => read ::= n))
      assertEquals(read, List(1))

      val outlived = Async.group(endlessly.runToChannel)
      val last = outlived.read()
      last match
        case Left(gears.async.Channel.Failed(_: gears.async.ChannelCancelledException)) => ()
        case other                                                                      => fail(s"read $other")
  }

  private def endlessly: Stream[Int] =
    Stream.evalSink(Future.Promise[Unit]().asFuture.await)

  test("++ is one stream's elements and then the other's, which is not begun until the first has ended") {
    Async.fromSync:
      var log = Vector.empty[String]
      val first = of(1, 2).map { n => log :+= s"first $n"; n }
      val second = Stream.withEmitter[Int] { emit => log :+= "second begun"; emit(3) }
      val out =
        (Stream.evalSink { log :+= "before" } ++ first ++ second ++ Stream.evalSink { log :+= "after" }).runToList
      assertEquals(out, List(1, 2, 3))
      assertEquals(log, Vector("before", "first 1", "first 2", "second begun", "after"))
  }

  test("++ does not begin its second stream if the first fails, or if downstream wants no more") {
    Async.fromSync:
      var begun = false
      val second = Stream.withEmitter[Int] { emit => begun = true; emit(9) }
      val failing = Stream.withEmitter[Int] { emit => emit(1); throw new IllegalStateException("boom") }
      val failure = intercept[IllegalStateException]((failing ++ second).runToList)
      assertEquals(failure.getMessage, "boom")
      assertEquals((of(1, 2, 3) ++ second).take(2).runToList, List(1, 2))
      assert(!begun)
  }

  test("merge runs both streams at once, to the end of each, and fails as either does") {
    Async.fromSync:
      def paced(xs: Int*) = of(xs*).map { n => sleep(n); n }
      // Interleaved as they come, and the slower one is not cut short by the other's end.
      assertEquals(paced(10, 110, 210).merge(paced(60, 160)).runToList, List(10, 60, 110, 160, 210))
      val failing = Stream.withEmitter[Int] { _ => sleep(20); throw new IllegalStateException("boom") }
      val endless = Stream.withEmitter[Int] { _ => sleep(60_000) }
      val failure = withTimeoutOption(5.seconds)(intercept[IllegalStateException](endless.merge(failing).runToList))
      assertEquals(failure.map(_.getMessage), Some("boom"))
  }

  test("parEvalMapUnordered runs no more than its parallelism at once, and emits serially") {
    Async.fromSync:
      val running = AtomicInteger(0)
      val most = AtomicInteger(0)
      val emitting = AtomicInteger(0)
      var overlapped = false
      val out = of((1 to 12)*)
        .parEvalMapUnordered(3) { n =>
          most.accumulateAndGet(running.incrementAndGet(), math.max)
          sleep(30)
          running.decrementAndGet()
          n
        }
        .map { n =>
          if emitting.incrementAndGet() > 1 then overlapped = true
          sleep(2) // long enough for another emit to overlap this one, were they not one at a time
          emitting.decrementAndGet()
          n
        }
        .runToList
      assertEquals(out.sorted, (1 to 12).toList)
      assertEquals(most.get(), 3)
      assert(!overlapped)
  }

  test("parEvalMapUnordered's failure fails the stream at once, though upstream is waiting") {
    Async.fromSync:
      var cancelled = false
      val upstream = Stream.withEmitter[Int] { sink =>
        sink(1)
        try sleep(60_000) // upstream has nothing more for a long time
        catch
          case e: Throwable =>
            cancelled = true
            throw e
      }
      val result = withTimeoutOption(5.seconds):
        intercept[IllegalStateException]:
          upstream.parEvalMapUnordered(2)(_ => throw new IllegalStateException("boom")).foreachDrop
      assertEquals(result.map(_.getMessage), Some("boom"))
      assert(cancelled)
  }

  test(
    "a resource used by a parallel stage's work is open for as long as the work, and no more of them than are worked on"
  ) {
    Async.fromSync:
      val open = AtomicInteger(0)
      val closed = AtomicInteger(0)
      val mostOpen = AtomicInteger(0)
      def res(n: Int)(using Scope, Async) = Scope.bracket {
        mostOpen.accumulateAndGet(open.incrementAndGet(), math.max); n
      } { _ =>
        open.decrementAndGet()
        closed.incrementAndGet()
      }
      val out = of(1, 2, 3, 4)
        .parEvalMapUnordered(2) { n =>
          Scope {
            val x = res(n)
            sleep(50)
            (x, open.get())
          }
        }
        .runToList
      assertEquals(out.map(_._1).sorted, List(1, 2, 3, 4))
      assert(out.forall(_._2 >= 1), "released under its work")
      assertEquals(mostOpen.get(), 2)
      assertEquals(closed.get(), 4)
      assertEquals(open.get(), 0)
  }

  test("a resource used by a stage's work is released before its result goes on") {
    Async.fromSync:
      var log = Vector.empty[String]
      def note(s: String) = synchronized { log :+= s }
      def res(using Scope, Async) = Scope.bracket { note("open"); 1 }(_ => note("close"))
      of(0)
        .parEvalMapUnordered(1)(_ => Scope { val n = res; sleep(50); note("worked"); n })
        .map(n => note("taken"))
        .foreachDrop
      assertEquals(log, Vector("open", "worked", "close", "taken"))
  }

  test("parJoin runs the inner streams at once and emits serially") {
    Async.fromSync:
      val out = of(300, 100, 200)
        .map(ms => Stream.withEmitter[Int] { sink => sleep(ms); sink(ms); sink(ms + 1) })
        .parJoin(3)
        .runToList
      assertEquals(out, List(100, 101, 200, 201, 300, 301))
  }

  test("a stream that uses a resource for its run, run by parJoin, has it until it has ended") {
    Async.fromSync:
      var log = Vector.empty[String]
      def note(s: String) = synchronized { log :+= s }
      def res(n: Int)(using Scope, Async) = Scope.bracket { note(s"open $n"); n }(_ => note(s"close $n"))
      val out = of(1)
        .map(n => Stream.withEmitter[Int] { sink => Scope { val x = res(n); sleep(50); note(s"emit $x"); sink(x) } })
        .parJoin(2)
        .runToList
      assertEquals(out, List(1))
      assertEquals(log, Vector("open 1", "emit 1", "close 1"))
  }

  test("a failure in parJoin releases what was acquired") {
    Async.fromSync:
      val closed = AtomicInteger(0)
      def res(using Scope, Async) = Scope.bracket(1)(_ => closed.incrementAndGet())
      val failure = intercept[IllegalStateException]:
        holding(res)
          .map(_ => Stream.withEmitter[Int](_ => throw new IllegalStateException("boom")))
          .parJoin(2)
          .foreachDrop
      assertEquals(failure.getMessage, "boom")
      assertEquals(closed.get(), 1)
  }

  test("after a failure parEvalMapUnordered begins no more work and emits nothing more") {
    Async.fromSync:
      val begun = AtomicInteger(0)
      val taken = AtomicInteger(0)
      // Upstream does not suspend between elements, so it is not stopped by cancellation alone.
      val failure = intercept[IllegalStateException]:
        of((1 to 1000)*)
          .parEvalMapUnordered(1) { n =>
            begun.incrementAndGet()
            if n == 3 then throw new IllegalStateException("boom")
            n
          }
          .map(_ => taken.incrementAndGet())
          .foreachDrop
      assertEquals(failure.getMessage, "boom")
      assertEquals(begun.get(), 3)
      assertEquals(taken.get(), 2)
  }

  test("take stops upstream once it has what it wants, and releases what upstream acquired") {
    Async.fromSync:
      var emitted = 0
      var closed = 0
      val endless = holding(Scope.bracket(0)(_ => closed += 1))
        .flatMap(_ => Stream.withEmitter[Int] { sink => while true do { emitted += 1; sink(emitted) } })
      assertEquals(endless.take(3).runToList, List(1, 2, 3))
      assertEquals(emitted, 3)
      assertEquals(closed, 1)
      assertEquals(endless.take(0).runToList, Nil)
      assertEquals(closed, 1) // nothing run, nothing acquired
  }

  test("take stops a parallel upstream") {
    Async.fromSync:
      val endless = Stream.withEmitter[Int] { sink =>
        var n = 0; while true do { n += 1; sink(n) }
      }
      val out = withTimeoutOption(5.seconds)(endless.parEvalMapUnordered(2)(n => n).take(4).runToList)
      assertEquals(out.map(_.size), Some(4))
  }

  test("an inner take stops its own stream only") {
    Async.fromSync:
      val out = of(1, 2, 3).flatMap(n => of(n, n * 10, n * 100).take(2)).take(5).runToList
      assertEquals(out, List(1, 10, 2, 20, 3))
  }

  /** Words from pieces cut anywhere. */
  private def words(pieces: Stream[String], ended: () => Unit = () => ()): Stream[String] =
    Stream.withEmitter[String] { emit =>
      var pending = ""
      for piece <- pieces do
        val parts = (pending + piece).split(" ", -1)
        parts.init.foreach(emit(_))
        pending = parts.last
      ended()
      if pending.nonEmpty then emit(pending)
    }

  test("a for over a stream keeps state between elements and emits what is left at the end, anew for each run") {
    Async.fromSync:
      val out = words(of("ab", "c d", "e", "f gh i", " "))
      assertEquals(out.runToList, List("abc", "def", "gh", "i"))
      assertEquals(out.runToList, List("abc", "def", "gh", "i"))
      assertEquals(words(of[String]()).runToList, Nil)
  }

  test("a for over a stream runs within upstream: on its thread, an element at a time") {
    Async.fromSync:
      var log = List.empty[String]
      var threads = Set.empty[Thread]
      val source = Stream.withEmitter[String] { sink =>
        for piece <- List("a b", " c") do
          threads += Thread.currentThread()
          log :+= s"up $piece"
          sink(piece)
      }
      words(source).sink { w => threads += Thread.currentThread(); log :+= s"down $w" }.foreachDrop
      assertEquals(log, List("up a b", "down a", "up  c", "down b", "down c"))
      assertEquals(threads.size, 1)
  }

  test("a take stops a for over a stream, releases what it acquired, and what is after the for is not run") {
    Async.fromSync:
      var closed = 0
      var ended = 0
      val endless = holding(Scope.bracket(0)(_ => closed += 1))
        .flatMap(_ => Stream.withEmitter[String] { sink => while true do sink("a b c ") })
      assertEquals(words(endless, () => ended += 1).take(4).runToList, List("a", "b", "c", "a"))
      assertEquals(closed, 1)
      assertEquals(ended, 0)
  }

  test("what is after a for is not run for a stream that failed, and its failure is the stream's") {
    Async.fromSync:
      var ended = 0
      val failing = Stream.withEmitter[String] { sink => sink("a b"); throw new IllegalStateException("up") }
      var seen = List.empty[String]
      val up = intercept[IllegalStateException]:
        words(failing, () => ended += 1).sink(w => seen :+= w).foreachDrop
      assertEquals(up.getMessage, "up")
      assertEquals(seen, List("a"))
      assertEquals(ended, 0)
      val end = intercept[IllegalStateException]:
        words(of("a b"), () => throw new IllegalStateException("end")).foreachDrop
      assertEquals(end.getMessage, "end")
  }

  test("a resource's release runs to its end when the stream is cancelled, in a parallel stage's work too") {
    Async.fromSync:
      for parallel <- List(false, true) do
        val using0 = Future.Promise[Unit]()
        var released = false
        def res(using Scope, Async) = Scope.bracket(1) { _ =>
          sleep(50) // what a release does that waits: a graceful close
          released = true
        }
        val waiting = holding(res)
        val stream =
          if parallel then waiting.parEvalMapUnordered(2) { _ => using0.complete(Success(())); sleep(60000) }
          else waiting.map { x => using0.complete(Success(())); x }.sink(_ => sleep(60000))
        val running = Future(stream.foreachDrop)
        using0.asFuture.await
        running.cancel()
        running.awaitResult
        assert(released, s"released (parallel: $parallel)")
  }

  test("filter keeps the elements it holds of, in a for with an if too") {
    Async.fromSync:
      assertEquals(of(1, 2, 3, 4, 5).filter(_ % 2 == 1).runToList, List(1, 3, 5))
      val tens = for x <- of(1, 2, 3, 4) if x % 2 == 0 yield x * 10
      assertEquals(tens.runToList, List(20, 40))
      val stage = Stream.withEmitter[Int] { emit => for x <- of(1, 2, 3, 4) if x > 2 do emit(x) }
      assertEquals(stage.runToList, List(3, 4))
  }

  test("runToChannel's channel fails as its stream does, after its last element") {
    Async.fromSync:
      val ended = of(1, 2).runToChannel
      assertEquals(List(ended.read(), ended.read()), List(Right(1), Right(2)))
      assertEquals(ended.read(), Left(gears.async.Channel.Closed))
      var closed = 0
      val failing = holding(Scope.bracket(1)(_ => closed += 1))
        .flatMap(n => Stream.withEmitter[Int] { emit => emit(n); throw new IllegalStateException("boom") })
        .runToChannel
      assertEquals(failing.read(), Right(1))
      failing.read() match
        case Left(gears.async.Channel.Failed(cause)) => assertEquals(cause.getMessage, "boom")
        case other                                   => fail(s"read $other")
      assertEquals(closed, 1) // what the stream held was released before its failure was handed over
      val again = failing.read()
      assert(again.isLeft)
  }

  test("parEvalSink works on elements in parallel, emits nothing, and what its work uses is open until it is done") {
    Async.fromSync:
      val open = AtomicInteger(0)
      val mostAtWork = AtomicInteger(0)
      val atWork = AtomicInteger(0)
      val done = AtomicInteger(0)
      val released = java.util.concurrent.atomic.AtomicBoolean(false)
      def res(n: Int)(using Scope, Async) = Scope.bracket { open.incrementAndGet(); n }(_ => open.decrementAndGet())
      val out = of(1, 2, 3, 4, 5, 6)
        .parEvalSink(3) { n =>
          Scope {
            res(n)
            mostAtWork.accumulateAndGet(atWork.incrementAndGet(), math.max)
            sleep(50)
            if open.get() < 1 then released.set(true)
            atWork.decrementAndGet()
            done.incrementAndGet()
          }
        }
        .runToList
      assertEquals(out, Nil)
      assert(!released.get(), "released under its work")
      assertEquals(done.get(), 6)
      assertEquals(mostAtWork.get(), 3)
      assertEquals(open.get(), 0)
  }

  test("parEvalSink fails as its work does, at once") {
    Async.fromSync:
      val started = AtomicInteger(0)
      val e = intercept[IllegalStateException]:
        withTimeoutOption(5.seconds):
          of(1, 2, 3, 4)
            .parEvalSink(2) { n =>
              started.incrementAndGet()
              if n == 1 then throw new IllegalStateException("boom") else sleep(60000)
            }
            .foreachDrop
      assertEquals(e.getMessage, "boom")
      assert(started.get() <= 3)
  }

  test("map and sink perform what suspends within upstream: an element at a time, in order") {
    Async.fromSync:
      var log = Vector.empty[String]
      val source = Stream.withEmitter[Int] { emit =>
        for n <- List(30, 10, 20) do
          log :+= s"up $n"
          emit(n)
      }
      val out = source.map { ms => sleep(ms); log :+= s"mapped $ms"; ms / 10 }.runToList
      assertEquals(out, List(3, 1, 2)) // as they came, not as they would have finished
      assertEquals(log, Vector("up 30", "mapped 30", "up 10", "mapped 10", "up 20", "mapped 20"))
      log = Vector.empty
      val none = source.sink { ms => sleep(ms); log :+= s"sunk $ms" }.runToList
      assertEquals(none, Nil)
      assertEquals(log, Vector("up 30", "sunk 30", "up 10", "sunk 10", "up 20", "sunk 20"))
  }

  test("map fails as its function does, and keeps what an element needs while it works on it") {
    Async.fromSync:
      var log = Vector.empty[String]
      def res(n: Int)(using Scope, Async) = Scope.bracket { log :+= s"open $n"; n }(_ => log :+= s"close $n")
      val out =
        of(1, 2)
          .flatMap(n => holding(res(n)))
          .map { n => sleep(10); log :+= s"use $n"; n }
          .runToList
      assertEquals(out, List(1, 2))
      assertEquals(log, Vector("open 1", "use 1", "close 1", "open 2", "use 2", "close 2"))
      val e = intercept[IllegalStateException]:
        of(1, 2, 3).map(n => if n == 2 then throw new IllegalStateException("boom") else n).runToList
      assertEquals(e.getMessage, "boom")
  }

  test("concurrently runs another stream beside this one, drops what it emits, and stops it when this one ends") {
    Async.fromSync:
      val beside = AtomicInteger(0)
      val ticking = Stream.withEmitter[Int] { emit => while true do { sleep(10); beside.incrementAndGet(); emit(0) } }
      val out = of(1, 2, 3).map { n => sleep(40); n }.concurrently(ticking).runToList
      assertEquals(out, List(1, 2, 3))
      val ticks = beside.get()
      assert(ticks >= 3, s"ran beside it: $ticks")
      sleep(60)
      assertEquals(beside.get(), ticks) // stopped with it
      // One that ends first changes nothing.
      var done = false
      val after = of(1, 2).map { n => sleep(30); n }.concurrently(Stream.evalSink { done = true }).runToList
      assertEquals(after, List(1, 2))
      assert(done)
  }

  test("concurrently fails as the stream beside fails, at once, and a take stops both") {
    Async.fromSync:
      val failing = Stream.evalSink { sleep(30); throw new IllegalStateException("beside") }
      val e = intercept[IllegalStateException]:
        withTimeoutOption(5.seconds):
          of(1).map { n => sleep(60000); n }.concurrently(failing).foreachDrop
      assertEquals(e.getMessage, "beside")
      val own = intercept[IllegalStateException]:
        of(1)
          .map[Int](_ => throw new IllegalStateException("own"))
          .concurrently(Stream.evalSink(sleep(60000)))
          .foreachDrop
      assertEquals(own.getMessage, "own")
      val beside = AtomicInteger(0)
      val ticking = Stream.withEmitter[Int] { emit => while true do { sleep(10); beside.incrementAndGet(); emit(0) } }
      val endless = Stream.withEmitter[Int] { emit =>
        var n = 0; while true do { sleep(5); n += 1; emit(n) }
      }
      assertEquals(endless.concurrently(ticking).take(3).runToList, List(1, 2, 3))
      val ticks = beside.get()
      sleep(60)
      assertEquals(beside.get(), ticks)
  }

  test("untilNull asks for each element until there is none, anew for each run") {
    Async.fromSync:
      var asked = 0
      val source = Stream.untilNull[String] { asked += 1; if asked % 4 != 0 then asked.toString else null }
      assertEquals(source.runToList, List("1", "2", "3"))
      assertEquals(source.runToList, List("5", "6", "7"))
      assertEquals(asked, 8)
      assertEquals(source.take(2).runToList, List("9", "10"))
      assertEquals(asked, 10) // nothing asked for that was not taken
  }

  test("foreach performs and emits nothing; through applies a pipe") {
    Async.fromSync:
      var seen = List.empty[Int]
      val out = of(1, 2, 3).through(_.map(_ * 2)).sink(n => seen :+= n).runToList
      assertEquals(out, Nil)
      assertEquals(seen, List(2, 4, 6))
      assertEquals(Stream(1, 2).runToList ++ Stream.empty.runToList, List(1, 2))
  }

  test("handleErrorWith goes on with the handler's stream after upstream's failure") {
    Async.fromSync:
      val failing = Stream.withEmitter[Int] { sink => sink(1); throw new IllegalStateException("boom") }
      val out = failing.handleErrorWith(e => of(-1, e.getMessage.length)).runToList
      assertEquals(out, List(1, -1, 4))
      val inPar =
        of(1, 2)
          .parEvalMapUnordered(2)(_ => throw new IllegalStateException("boom"))
          .handleErrorWith(_ => of(0))
          .runToList
      assertEquals(inPar, List(0))
  }

  test("handleErrorWith leaves downstream's failure, and a take's stop, alone") {
    Async.fromSync:
      var handled = false
      val failure = intercept[IllegalStateException]:
        of(1, 2)
          .handleErrorWith { _ => handled = true; of(0) }
          .map(_ => throw new IllegalStateException("down"))
          .foreachDrop
      assertEquals(failure.getMessage, "down")
      val out = of(1, 2, 3).handleErrorWith { _ => handled = true; of(0) }.take(1).runToList
      assertEquals(out, List(1))
      assert(!handled)
  }

  test("runToChannel's stream is stopped when its reader cancels the channel") {
    Async.fromSync:
      val released = Future.Promise[Unit]()
      val endless = Stream.withEmitter[Int] { emit =>
        try
          var n = 0
          while true do
            emit(n)
            n += 1
        finally released.complete(Success(()))
      }
      val ch = endless.runToChannel
      val first = ch.read()
      assertEquals(first, Right(0))
      ch.cancel()
      val stopped = withTimeoutOption(5.seconds)(released.asFuture.await)
      assertEquals(stopped, Some(()))
      val after = ch.read()
      assert(after.isLeft)
  }

  test("runToChannel closes its channel when the stream ends") {
    Async.fromSync:
      val ch = of(1, 2).runToChannel
      assertEquals(ch.read(), Right(1))
      assertEquals(ch.read(), Right(2))
      val held5 = ch.read().isLeft
      assert(held5)
  }

  test("Text.decoding keeps a character cut across chunks until the rest of it has come") {
    Async.fromSync:
      val text = "h\u00e9llo \u20ac \ud834\udd1e!" // characters of two, three and four bytes
      val bytes = text.getBytes(StandardCharsets.UTF_8)
      val aByteAtATime = of(bytes.map(b => ByteChunk.wrap(Array(b)))*)
      val out = aByteAtATime.through(Text.decoding(StandardCharsets.UTF_8)).runToList
      assertEquals(out.mkString, text)
      assert(out.forall(_.nonEmpty), "something was emitted for a chunk that completed no character")
      val whole = of(ByteChunk.wrap(bytes)).through(Text.decoding(StandardCharsets.UTF_8)).runToList
      assertEquals(whole, List(text))
  }

  test("Text.decoding replaces a character the stream ends within") {
    Async.fromSync:
      val bytes = "ok\u20ac".getBytes(StandardCharsets.UTF_8).dropRight(1)
      val out = of(ByteChunk.wrap(bytes)).through(Text.decoding(StandardCharsets.UTF_8)).runToList
      assertEquals(out.mkString, "ok\ufffd")
  }

  test("Text.lines cuts text at its line endings, wherever the text itself was cut") {
    Async.fromSync:
      val out = of("a\r", "\nb", "c\n", "\nlast").through(Text.lines).runToList
      assertEquals(out, List("a", "bc", "", "last"))
      assertEquals(of("one\n").through(Text.lines).runToList, List("one"))
      assertEquals(of[String]().through(Text.lines).runToList, Nil)
  }

  test("eval is a stream of what was done, done each time it is run") {
    Async.fromSync:
      var done = 0
      val stream = Stream.eval { sleep(10); done += 1; done }
      assertEquals(stream.runToList, List(1))
      assertEquals((stream ++ stream).runToList, List(2, 3))
  }

  test("sleep emits nothing, and ends when its time has passed") {
    Async.fromSync:
      val start = System.nanoTime()
      val out = (of(1) ++ Stream.sleep(100.millis) ++ of(2)).runToList
      val took = (System.nanoTime() - start) / 1_000_000
      assertEquals(out, List(1, 2))
      assert(took >= 100, s"it ended after $took ms")
  }

  test("ticks are a period apart, on a clock that a slow downstream does not delay") {
    Async.fromSync:
      // A machine that stalls makes the stream pass over ticks, as it should. So what must hold however late the ticks
      // are is checked on every run, and that none is passed over needlessly on the first run without a stall.
      def seen(expected: List[Long])(run: => List[Long]): Boolean =
        Iterator.continually(run).take(20).contains(expected)

      val all = seen(List(1L, 2L, 3L, 4L)):
        val start = System.nanoTime()
        val at = Stream.ticks(50.millis).take(4).map(n => n -> (System.nanoTime() - start) / 1_000_000).runToList
        for (n, ms) <- at do assert(ms >= n * 50, s"tick $n came after $ms ms")
        val ns = at.map(_._1)
        for (n, next) <- ns.zip(ns.drop(1)) do assert(next > n, s"tick $next came after tick $n")
        ns
      assert(all, "ticks were passed over on every run")

      // Each element takes more than a period and less than two: every other tick is passed over.
      val others = seen(List(1L, 3L, 5L)):
        val ns = Stream.ticks(50.millis).map { n => sleep(60); n }.take(3).runToList
        for (n, next) <- ns.zip(ns.drop(1)) do assert(next >= n + 2, s"tick $next came after tick $n")
        ns
      assert(others, "more than every other tick was passed over on every run")
  }

  test("ticks beside a stream are stopped when it has ended") {
    Async.fromSync:
      val ticked = AtomicInteger(0)
      val third = Future.Promise[Unit]()
      val out = withTimeoutOption(5.seconds) {
        Stream
          .eval(third.await)
          .concurrently(
            Stream.ticks(50.millis).sink(_ => if ticked.incrementAndGet() == 3 then third.complete(Success(())))
          )
          .runToList
      }
      assertEquals(out, Some(List(())))
      val seen = ticked.get()
      sleep(150)
      assertEquals(ticked.get(), seen)
  }

  test("timeout fails a stream that has not ended in its time, and releases what it had acquired") {
    Async.fromSync:
      var log = Vector.empty[String]
      val held = holding(Scope.bracket { log :+= "open"; 1 }(_ => log :+= "close"))
      val failure =
        try
          held.map { n => sleep(60_000); n }.timeout(100.millis).runToList
          None
        catch case e: java.util.concurrent.TimeoutException => Some(e)
      assert(failure.isDefined, "it ended without failing")
      assertEquals(log, Vector("open", "close"))
      // In time, it is the stream it was; and its failure can be handled as any other.
      assertEquals(of(1, 2, 3).timeout(5.seconds).take(2).runToList, List(1, 2))
      val handled = Stream.sleep(60.seconds).timeout(50.millis).handleErrorWith(_ => of(0)).runToList
      assertEquals(handled, List(0))
  }

  test("takeWhile ends before the first element its test fails, and releases what upstream held") {
    Async.fromSync:
      var log = Vector.empty[String]
      val held = holding(Scope.bracket { log :+= "open"; 0 }(_ => log :+= "close"))
      val out = (held.flatMap(_ => of(1, 2, 3, 1)).takeWhile(_ < 3) ++ of(9)).runToList
      assertEquals(out, List(1, 2, 9))
      assertEquals(log, Vector("open", "close"))
      assertEquals(of(1, 2).takeWhile(_ => true).runToList, List(1, 2))
      assertEquals(of(1, 2).takeWhile(_ => false).runToList, Nil)
  }

  test("groupBy gives each key's elements to its own stream, in the order they came, each ending with upstream") {
    Async.fromSync:
      val keys = AtomicInteger(0)
      val out = withTimeoutOption(5.seconds) {
        of((1 to 30)*)
          .groupBy(_ % 3, buffer = 2)
          .map { (key, group) =>
            keys.incrementAndGet()
            group.map(key -> _)
          }
          .parJoin(3)
          .runToList
      }.getOrElse(fail("the groups did not end"))
      assertEquals(keys.get(), 3)
      for key <- 0 until 3 do assertEquals(out.collect { case (`key`, x) => x }, (1 to 30).filter(_ % 3 == key).toList)
  }

  test("groupBy forgets a group whose runner has ended: the next element of its key begins another") {
    Async.fromSync:
      val groups = AtomicInteger(0)
      val out = withTimeoutOption(5.seconds) {
        of(1, 2, 3)
          .map { n => sleep(50); n } // each after the group before it has ended
          .groupBy(_ => "one key")
          .map { (_, group) =>
            groups.incrementAndGet()
            group.take(1)
          }
          .parJoin(2)
          .runToList
      }
      assertEquals(out, Some(List(1, 2, 3)))
      assertEquals(groups.get(), 3)
  }

  test("groupBy goes on where a group's runner ends while upstream waits for room in the group") {
    Async.fromSync:
      val grouped = of((1 to 6)*)
        .groupBy(_ => "one key", buffer = 1)
        .map((_, group) =>
          group.take(1).map { n => sleep(50); n }
        ) // meanwhile one waits in it, and upstream with the next
        .parJoin(2)
      val firsts = withTimeoutOption(5.seconds)(grouped.runToList)
      assertEquals(firsts.map(_.head), Some(1))
      assert(firsts.exists(_.length > 1), s"the elements after the first group were lost: $firsts")
  }

  test("groupBy holds upstream back while a group that is not read has its buffer full") {
    Async.fromSync:
      val taken = AtomicInteger(0)
      val release = Future.Promise[Unit]()
      val running = Future {
        of((1 to 20)*)
          .map { n => taken.incrementAndGet(); n }
          .groupBy(_ => 0, buffer = 4)
          .map((_, group) => Stream.evalSink(release.asFuture.await) ++ group)
          .parJoin(1)
          .runToList
      }
      sleep(200)
      val before = taken.get()
      assert(before <= 6, s"$before elements were taken with nobody reading the group")
      release.complete(Success(()))
      assertEquals(running.await, (1 to 20).toList)
  }

  test("repeat runs a stream again each time it ends, acquiring and releasing what it does each time") {
    Async.fromSync:
      var log = Vector.empty[String]
      var runs = 0
      val held =
        holding(Scope.bracket {
          runs += 1; log :+= s"open $runs"; runs
        }(n => log :+= s"close $n"))
      val out = held.flatMap(n => of(n, n * 10)).repeat.take(5).runToList
      assertEquals(out, List(1, 10, 2, 20, 3))
      assertEquals(log, Vector("open 1", "close 1", "open 2", "close 2", "open 3", "close 3"))
  }

  test("Stream.merge runs its streams at once, to the end of each, whatever their types") {
    Async.fromSync:
      def after(ms: Int, x: Int | String) = Stream.eval { sleep(ms); x }
      val start = System.nanoTime()
      val out: List[Int | String] = Stream.merge(after(150, 1), after(50, "two"), after(100, 3)).runToList
      val took = (System.nanoTime() - start) / 1_000_000
      assertEquals(out, List("two", 3, 1))
      assert(took < 290, s"they ran one after another: $took ms")
      assertEquals(Stream.merge(List.empty[Stream[Int]]*).runToList, Nil)
      val failure = intercept[IllegalStateException]:
        Stream.merge(after(60_000, 1), Stream.eval(throw new IllegalStateException("boom"))).runToList
      assertEquals(failure.getMessage, "boom")
  }

  /** Runs each group of `stream` in a future of its own: how the stream ended, and what each was given and how it did.
    */
  private def eachGroup(stream: Stream[Int], most: Int = Int.MaxValue)(using
      spawn: Async.Spawn
  ): (Try[Unit], List[(List[Int], Try[Unit])]) =
    val groups = List.newBuilder[Future[(List[Int], Try[Unit])]]
    def runs(group: Stream[Int]): Future[(List[Int], Try[Unit])] =
      Future:
        val read = List.newBuilder[Int]
        val how = Try(group.foreach(n => read += n))
        (read.result(), how)
    val ended = Try(stream.groupBy(_ % 2).take(most).foreach((_, group) => groups += runs(group)))
    (ended, groups.result().map(_.await))

  test("groupBy fails each of its groups as upstream fails, after what the group was sent") {
    Async.fromSync:
      val boom = new IllegalStateException("boom")
      val failing = Stream.withEmitter[Int] { emit => (1 to 5).foreach(emit(_)); throw boom }
      val (ended, groups) = eachGroup(failing)
      assertEquals(ended, Failure(boom))
      assertEquals(groups, List((List(1, 3, 5), Failure(boom)), (List(2, 4), Failure(boom))))
  }

  test("groupBy's groups end where downstream wants no more of them, and fail where upstream is cancelled") {
    Async.fromSync:
      val (stopped, ends) = eachGroup(of(1, 2, 3, 4), most = 2)
      assertEquals(stopped, Success(()))
      assertEquals(ends, List((List(1), Success(())), (List(2), Success(()))))

      val begun = Future.Promise[Stream[Int]]()
      val waiting = Stream.withEmitter[Int] { emit => emit(1); Future.Promise[Unit]().asFuture.await }
      val grouping = Future(waiting.groupBy(_ % 2).foreach((_, group) => begun.complete(Success(group))))
      val group = begun.asFuture.await
      grouping.cancel()
      var read = List.empty[Int]
      intercept[gears.async.ChannelCancelledException](group.foreach(n => read ::= n))
      assertEquals(read, List(1))
  }

  test("groupBy with as many groups as it may have drops the elements of another key, and holds nothing back") {
    Async.fromSync:
      val release = Future.Promise[Unit]()
      val out = withTimeoutOption(5.seconds) {
        // Keys 0 and 1 have the two groups; key 2 comes while both are open, and again once one has ended.
        of(0, 1, 2, 10, 11, 12)
          .map { n => if n == 12 then { release.complete(Success(())); sleep(100) }; n }
          .groupBy(_ % 10, maxGroups = 2)
          .map { (key, group) =>
            // Group 0 ends once 12 is on its way, making room for it; the others go on to the end.
            if key == 0 then group.take(2) else group
          }
          .parJoin(2)
          .runToList
      }.getOrElse(fail("a group was held back"))
      assertEquals(out.sorted, List(0, 1, 10, 11, 12))
  }

  test("conflate joins what upstream emits while downstream is busy, in order, and no more than it is given room for") {
    Async.fromSync:
      val out = of((1 to 60)*)
        .map(_.toString)
        .conflate(40, _.length.toLong)(_ + "," + _)
        .map { joined => sleep(5); joined }
        .runToList
      // All of them, in the order they were emitted, in fewer elements than they were emitted in.
      assertEquals(out.mkString(",").split(',').map(_.toInt).toList, (1 to 60).toList)
      assert(out.size < 60, s"nothing was joined: $out")
      // What waited weighed its digits, which were forty at most.
      assert(out.forall(_.count(_ != ',') <= 40), s"more waited than there was room for: $out")
      // One that alone weighs more than there is room for is emitted alone.
      val heavy = of("a" * 100, "b" * 100).conflate(40, _.length.toLong)(_ + _).map { x => sleep(5); x }.runToList
      assertEquals(heavy, List("a" * 100, "b" * 100))
      assertEquals(Stream.empty.conflate[Int](10, _ => 1L)(_ + _).runToList, Nil)
  }

  test("conflate fails as upstream fails, after what it had emitted, and stops upstream when downstream is done") {
    Async.fromSync:
      val failing = Stream.withEmitter[Int] { emit => emit(1); emit(2); throw new IllegalStateException("upstream") }
      var seen = 0
      val e = intercept[IllegalStateException]:
        failing.conflate(10, _ => 1L)(_ + _).foreach(n => seen += n)
      assertEquals(e.getMessage, "upstream")
      assertEquals(seen, 3)
      // Downstream wants no more, or fails: upstream, which would never end, is stopped.
      val emitted = AtomicInteger(0)
      val endless = Stream.withEmitter[Int] { emit => while true do { emitted.incrementAndGet(); emit(1) } }
      val two = withTimeoutOption(5.seconds)(endless.conflate(4, _ => 1L)(_ + _).take(2).runToList)
      assertEquals(two.map(_.size), Some(2))
      val own = intercept[IllegalStateException]:
        withTimeoutOption(5.seconds):
          endless.conflate(4, _ => 1L)(_ + _).foreach(_ => throw new IllegalStateException("downstream"))
      assertEquals(own.getMessage, "downstream")
      val after = emitted.get()
      sleep(50)
      assertEquals(emitted.get(), after) // stopped with it
  }
}
