package gears.async.streams

import gears.async.Async
import gears.async.AsyncOperations.sleep
import gears.async.CancelSource
import gears.async.Future
import gears.async.default.given
import gears.async.streams.Scope
import gears.async.streams.Scope.{Opening, Resource}
import gears.async.streams.Stream
import gears.async.uninterruptible

import java.util.concurrent.atomic.AtomicBoolean
import scala.util.Success

class StreamScopeBehavior extends munit.FunSuite {

  private class Log:
    var entries = Vector.empty[String]
    def open(name: String, failing: Boolean = false)(using Scope, Async): String =
      Scope.bracket { entries :+= s"open $name"; name } { _ =>
        entries :+= s"close $name"
        if failing then throw new IllegalStateException(s"close $name")
      }

  test("a scope ends the futures begun in it, and then what was opened in it, the last first") {
    Async.fromSync:
      val order = java.util.concurrent.ConcurrentLinkedQueue[String]()
      def idling(name: String)(using Async.Spawn): Future[Unit] =
        val begun = Future.Promise[Unit]()
        val work = Future:
          begun.complete(Success(()))
          try Future.Promise[Unit]().await
          finally
            try uninterruptible(sleep(20)) // which then tells it that it was cancelled
            finally order.add(name): Unit
        begun.asFuture.await
        work
      Async.group: // whose the futures would be, were they not the scope's
        val left = Scope:
          Scope.defer(order.add("opened first"): Unit)
          val work = idling("begun")
          Scope.defer(order.add("opened last"): Unit)
          work
        val over = left.poll()
        assert(over.exists(_.isFailure), over.toString)
      assertEquals(order.toArray.toList, List[AnyRef]("begun", "opened last", "opened first"))
  }

  test("what a future opens in the scope it was begun in is there until the future is over") {
    Async.fromSync:
      val log = Log()
      Scope:
        val opened = Future.Promise[Unit]()
        Future {
          log.open("a") // the scope's, and not the future's
          opened.complete(Success(()))
          try Future.Promise[Unit]().await
          finally uninterruptible { sleep(20); log.entries :+= "use a" }
        }
        opened.asFuture.await
      assertEquals(log.entries, Vector("open a", "use a", "close a"))
  }

  test("what is opened in a scope is open at once, and closed when the scope ends, the last first, anew each time") {
    Async.fromSync:
      val log = Log()
      def both(using Scope, Async): String =
        val a = log.open("a")
        Scope.defer(log.entries :+= "between")
        val b = log.open(s"b of $a")
        s"$a and $b"
      assertEquals(Scope { val v = both; log.entries :+= s"use $v"; v.length }, 12)
      val once = Vector("open a", "open b of a", "use a and b of a", "close b of a", "between", "close a")
      assertEquals(log.entries, once)
      Scope(both)
      assertEquals(log.entries.size, once.size + 5)
  }

  test("a scope whose body fails closes what it had opened, and throws the body's failure") {
    Async.fromSync:
      val log = Log()
      val e = intercept[IllegalStateException]:
        Scope:
          log.open("a")
          log.open("b")
          throw new IllegalStateException("block")
      assertEquals(e.getMessage, "block")
      assertEquals(log.entries, Vector("open a", "open b", "close b", "close a"))
      // One that fails as it opens: the same, of what came before it.
      val log2 = Log()
      val second = intercept[IllegalStateException]:
        Scope:
          log2.open("a")
          Scope.bracket((throw new IllegalStateException("open")): String)(_ => ())
      assertEquals(second.getMessage, "open")
      assertEquals(log2.entries, Vector("open a", "close a"))
  }

  test("a scope whose body is left in another way than by a failure closes what it had opened too") {
    Async.fromSync:
      for thrown <- List[Throwable](new InterruptedException("stop"), new scala.util.control.ControlThrowable {}) do
        val log = Log()
        val left =
          try
            Scope:
              log.open("a")
              Scope.extend:
                log.open("b")
                throw thrown
          catch case e: Throwable => e
        assertEquals(left, thrown)
        assertEquals(log.entries, Vector("open a", "open b", "close b", "close a"), thrown.toString)
  }

  private class Own(log: Log, name: String)(using Opening) extends Resource:
    log.entries :+= s"open $name"
    def release()(using Ending, Async): Unit = log.entries :+= s"close $name"

  test(
    "what is made to live as long as a scope is released when it ends, in its turn, and at once where the scope has ended"
  ) {
    Async.fromSync:
      val log = Log()
      var kept: Scope | Null = null
      Scope: (s, _) ?=>
        kept = s
        log.open("a")
        Scope.open(Own(log, "b"))
        log.open("c")
        Scope.extend(Scope.open(Own(log, "d")))
        log.entries :+= "use"
      assertEquals(
        log.entries,
        Vector("open a", "open b", "open c", "open d", "use", "close d", "close c", "close b", "close a")
      )
      intercept[IllegalStateException](Scope.open(using kept.nn)(Own(log, "late")))
      assertEquals(log.entries.drop(9), Vector("open late", "close late"))
  }

  test("one opening makes one resource, while it lasts, and opens what it made") {
    Async.fromSync:
      val log = Log()
      Scope:
        val first = Scope.open(Own(log, "a"))
        // Given what is open already: not to be released twice.
        intercept[IllegalStateException](Scope.open(first))
        var kept: Opening | Null = null
        intercept[IllegalStateException]:
          Scope.open { o ?=>
            kept = o
            Own(log, "b")
            Own(log, "c")
          }
        intercept[IllegalStateException](Own(log, "d")(using kept.nn))
        log.entries :+= "use"
      assertEquals(log.entries, Vector("open a", "open b", "use", "close a"))
  }

  test("what fails after it is opened is released at once, and what fails as it is made is not") {
    Async.fromSync:
      val log = Log()
      Scope:
        intercept[IllegalArgumentException]:
          Scope.extend:
            val a = Scope.open(Own(log, "a"))
            if log.entries.nonEmpty then throw IllegalArgumentException("greeting")
            a
        intercept[IllegalArgumentException]:
          Scope.open:
            Own(log, "b")
            throw IllegalArgumentException("making")
        log.entries :+= "use"
      assertEquals(log.entries, Vector("open a", "close a", "open b", "use"))
  }

  test("what is made of several things fails with what it had opened closed at once, not when the scope ends") {
    Async.fromSync:
      val log = Log()
      Scope:
        val e = intercept[IllegalStateException]:
          val made: String = Scope.extend:
            log.open("a")
            throw new IllegalStateException("made")
          made
        assertEquals(e.getMessage, "made")
        assertEquals(log.entries, Vector("open a", "close a"))
        // Made whole, it is the enclosing scope's, and lasts as long.
        val made = Scope.extend(log.open("b") + log.open("c"))
        assertEquals(made, "bc")
        assertEquals(log.entries.drop(2), Vector("open b", "open c"))
      assertEquals(log.entries.drop(4), Vector("close c", "close b"))
  }

  test("what is made of several things as its maker is cancelled is closed at once, and not handed over") {
    Async.fromSync:
      val log = Log()
      Scope:
        val source = CancelSource()
        val made = source.signal.interrupts:
          Scope.extend:
            val a = log.open("a")
            source.cancel() // and then it has no wait left that would tell it
            a
        assertEquals(made, None)
        assertEquals(log.entries, Vector("open a", "close a"))
  }

  test(
    "what a value made by extend opens later, in the scope it was made in, is closed when the enclosing scope ends"
  ) {
    Async.fromSync:
      val log = Log()
      Scope:
        // The block's scope is still there to open in once the block is done: it ends with the enclosing one.
        val later: () => String = Scope.extend:
          log.open("a")
          () => log.open("b")
        assertEquals(log.entries, Vector("open a"))
        later()
        later()
        assertEquals(log.entries, Vector("open a", "open b", "open b"))
      assertEquals(log.entries.drop(3), Vector("close b", "close b", "close a"))
  }

  test("each release is tried whatever the others did, and the first failure is thrown with the rest in it") {
    Async.fromSync:
      val log = Log()
      def all(using Scope, Async): Unit =
        log.open("a", failing = true)
        log.open("b")
        log.open("c", failing = true)
      val e = intercept[IllegalStateException](Scope(all))
      assertEquals(e.getMessage, "close c")
      assertEquals(e.getSuppressed.toList.map(_.getMessage), List("close a"))
      assertEquals(log.entries.drop(3), Vector("close c", "close b", "close a"))
      // What the body threw is not lost to a release's failure.
      val used = intercept[IllegalStateException](Scope { all; throw new IllegalStateException("use") })
      assertEquals(used.getMessage, "use")
      assertEquals(used.getSuppressed.toList.map(_.getMessage), List("close c"))
  }

  test("something opened in a scope that has ended fails, and is not left open") {
    Async.fromSync:
      val log = Log()
      var kept: Scope | Null = null
      Scope { kept = summon[Scope] }
      val e = intercept[IllegalStateException](log.open("late")(using kept.nn))
      assert(e.getMessage.contains("ended"), e.getMessage)
  }

  test("a scoped stream opens a scope for each run, and ends it when the run is over") {
    Async.fromSync:
      var log = Vector.empty[String]
      def res(using Scope, Async) = Scope.bracket { log :+= "open"; 1 }(_ => log :+= "close")
      val stream = Stream(0) ++ Stream.scoped { val n = res; Stream(n, n + 1).map { x => log :+= s"emit $x"; x } }
      assertEquals(stream.runToList, List(0, 1, 2))
      assertEquals(log, Vector("open", "emit 1", "emit 2", "close"))
      assertEquals(stream.take(2).runToList, List(0, 1))
      assertEquals(log.drop(4), Vector("open", "emit 1", "close"))
      val e = intercept[IllegalStateException](
        Stream.scoped { res; Stream.withEmitter[Int](_ => throw IllegalStateException("boom")) }.runToList
      )
      assertEquals(e.getMessage, "boom")
      assertEquals(log.drop(7), Vector("open", "close"))
  }

  test("what is opened as its scope ends is closed at once, as there is nothing else to close it") {
    Async.fromSync:
      // Opened by a future that began in the scope, and is opening still when the scope has ended.
      def late(opening: (Log, Future[Unit]) => (Scope, Async) ?=> String): Vector[String] =
        val log = Log()
        val begun = Future.Promise[Unit]()
        val ended = Future.Promise[Unit]()
        val late = summon[Async.Spawn]
        val opened = Scope: (s, _) ?=>
          val opened = Future { begun.complete(Success(())); opening(log, ended.asFuture) }(using late, late)
          begun.asFuture.await
          opened
        ended.complete(Success(()))
        val outcome = opened.awaitResult
        assert(outcome.failed.toOption.exists(_.isInstanceOf[IllegalStateException]), outcome.toString)
        log.entries
      val one = late { (log, ended) =>
        ended.await
        log.open("one")
      }
      assertEquals(one, Vector("open one", "close one"))
      val both = late { (log, ended) =>
        Scope.extend {
          log.open("a")
          log.open("b")
          ended.await
          "both"
        }
      }
      assertEquals(both, Vector("open a", "open b", "close b", "close a"))
  }

  test("a future spawned in a scope outlives the group it is spawned in, and ends before what was opened earlier") {
    Async.fromSync:
      val log = Log()
      val begun = Future.Promise[Unit]()
      val go = Future.Promise[Unit]()
      val went = Future.Promise[Unit]()
      Scope:
        log.open("a")
        Async.group:
          val spawn = summon[Scope].spawn
          Future {
            begun.complete(Success(()))
            go.await
            went.complete(Success(()))
            try sleep(60_000)
            finally log.entries :+= "future ended"
          }(using spawn, spawn): Unit
          begun.await
        // The group has ended, and the future goes on.
        go.complete(Success(()))
        went.await
      assertEquals(log.entries, Vector("open a", "future ended", "close a"))
  }

  test("a future spawned in a scope is waited for though the scope's user is cancelled") {
    Async.fromSync:
      val begun = Future.Promise[Unit]()
      val ended = AtomicBoolean()
      val user = Future:
        Scope:
          val spawn = summon[Scope].spawn
          Future {
            begun.complete(Success(()))
            try sleep(60_000)
            finally uninterruptible { sleep(50); ended.set(true) }
          }(using spawn, spawn): Unit
          sleep(60_000)
      begun.await
      user.cancel()
      val left = user.awaitResult
      assert(left.isFailure)
      assert(ended.get(), "the scope ended before its future had")
  }
}
