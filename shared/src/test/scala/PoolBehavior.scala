import gears.async.Async
import gears.async.AsyncOperations
import gears.async.Future
import gears.async.default.given
import gears.async.streams.Pool
import gears.async.streams.Scope

import scala.concurrent.duration.*

class PoolBehavior extends munit.FunSuite {

  /** What was opened and closed, as told from any thread: a pool closes what it has all at once. */
  private class Log:
    @volatile var entries = Vector.empty[String]
    private var opened = 0
    def add(entry: String): Unit = synchronized { entries :+= entry }
    def open(key: String)(using Scope, Async): String =
      val name = synchronized:
        opened += 1
        s"$key${opened}"
      Scope.bracket { add(s"open $name"); name }(_ => add(s"close $name"))

  /** Room for any number, of what is named `s`, and for one of anything else. */
  private val many: String => Int = name => if name.startsWith("s") then Int.MaxValue else 1

  /** Borrows one of `key`'s for a scope, and gives it back to be kept, or not. */
  private def use(pool: Pool[String, String], key: String, keep: Boolean = true, fresh: Boolean = false)(using
      Async
  ): (String, Boolean) = Scope:
    val lease = pool.lease(key, fresh)
    if keep then lease.keep()
    (lease.value, lease.reused)

  test("what is shared is lent to all who ask while anyone has it, and closed if one of them would not keep it") {
    Async.fromSync:
      val log = Log()
      Scope:
        val pool = Pool[String, String](idle = 1.minute, kept = 2, capacity = many)(log.open)
        Scope:
          val one = pool.lease("s")
          val two = pool.lease("s")
          assertEquals((one.value, two.value, one.reused, two.reused), ("s1", "s1", false, true))
          // A fresh one is another, and what is not shared is each borrower's own.
          val fresh = pool.lease("s", fresh = true)
          assertEquals(fresh.value, "s2")
          assertEquals((pool.lease("a").value, pool.lease("a").value), ("a3", "a4"))
          one.keep()
          two.keep()
          fresh.keep()
        // Given back by the last who had it, and kept: lent again, to as many as ask.
        assertEquals(log.entries.filter(_.startsWith("close")).toSet, Set("close a3", "close a4"))
        Scope:
          val one = pool.lease("s")
          val two = pool.lease("s")
          assertEquals((one.value, two.value), ("s1", "s1"))
          one.keep() // and the other does not: it is closed when both have done with it
        assertEquals(log.entries.last, "close s1")
        assertEquals(use(pool, "s"), ("s2", true))
  }

  test("what was given back to be kept is lent again, the last given back first, and what was not is closed") {
    Async.fromSync:
      val log = Log()
      Scope:
        val pool = Pool[String, String](idle = 1.minute, kept = 2)(log.open)
        val first = use(pool, "a")
        assertEquals(first, ("a1", false))
        val again = use(pool, "a")
        assertEquals(again, ("a1", true))
        val other = use(pool, "b")
        assertEquals(other, ("b2", false)) // each key has its own
        // Two at once are two, and both wait afterwards: the last given back is the next lent.
        Scope:
          val one = pool.lease("a")
          val two = pool.lease("a")
          assertEquals((one.value, two.value, two.reused), ("a1", "a3", false))
          one.keep()
          two.keep()
        val last = use(pool, "a")
        assertEquals(last._1, "a1") // given back last, as the scope ends the last opened first
        // One that is not said to be kept is closed as it is given back, and so is one whose user failed.
        val dropped = use(pool, "a", keep = false)
        assertEquals(dropped._1, "a1")
        assertEquals(log.entries.last, "close a1")
        val failed = scala.util.Try(Scope { pool.lease("a").value; throw new IllegalStateException("its user's") })
        assert(failed.isFailure)
        assertEquals(log.entries.last, "close a3")
        // A fresh one is opened though one waits, which waits on.
        val kept = use(pool, "b")
        val fresh = use(pool, "b", fresh = true)
        assertEquals((kept, fresh), (("b2", true), ("b4", false)))
        log.add("the pool's scope ends")
      // What waited is closed with the pool.
      val after = log.entries.dropWhile(_ != "the pool's scope ends").tail.toSet
      assertEquals(after, Set("close b2", "close b4"))
  }

  test("no more wait than are kept, and none for longer than it may") {
    Async.fromSync:
      val log = Log()
      Scope:
        val pool = Pool[String, String](idle = 100.millis, kept = 2)(log.open)
        Scope:
          val leases = List.fill(3)(pool.lease("a"))
          leases.foreach(_.keep())
        // Three were given back, the first opened last: it is the one too many.
        assertEquals(log.entries.filter(_.startsWith("close")), Vector("close a3"))
        val waited = System.nanoTime()
        while (System.nanoTime() - waited).nanos < 200.millis do () // no thread to sleep, on one platform
        val late = use(pool, "a")
        assertEquals(late, ("a4", false))
        assertEquals(log.entries.filter(_.startsWith("close")).toSet, Set("close a3", "close a2", "close a1"))
        // A pool that keeps none opens each anew.
        val none = Pool[String, String](idle = 1.minute, kept = 0)(log.open)
        val one = use(none, "c")
        val two = use(none, "c")
        assertEquals((one, two), (("c5", false), ("c6", false)))
  }

  test(
    "those who ask while the first of a key is opened wait for it, and share it if it is shared"
  ) {
    Async.fromSync:
      Scope:
        val opened = java.util.concurrent.atomic.AtomicInteger(0)
        val gate = Future.Promise[Unit]()
        val asked = java.util.concurrent.atomic.AtomicInteger(0)
        val pool = Pool[String, String](idle = 1.minute, kept = 8, capacity = many) { key =>
          asked.incrementAndGet()
          gate.asFuture.await
          s"$key${opened.incrementAndGet()}"
        }
        val done = Future.Promise[Unit]()
        def asking(key: String) = (1 to 4).map { _ =>
          Future:
            Scope:
              val lease = pool.lease(key)
              lease.keep()
              done.asFuture.await
              lease.value
        }
        val shared = asking("s")
        val own = asking("a")
        summon[AsyncOperations].sleep(100)
        // One of each key is being opened.
        assertEquals(asked.get(), 2)
        gate.complete(scala.util.Success(()))
        summon[AsyncOperations].sleep(100)
        done.complete(scala.util.Success(()))
        assertEquals(shared.map(_.await).toSet.size, 1, "of what is shared")
        assertEquals(own.map(_.await).toSet.size, 4, "of what is not")
        assertEquals(opened.get(), 5)
  }

  test("those who wait for one that fails to open fail with it, and the next who asks opens another") {
    Async.fromSync:
      Scope:
        val opened = java.util.concurrent.atomic.AtomicInteger(0)
        val pool = Pool[String, String](idle = 1.minute, kept = 8, capacity = many) { key =>
          val number = opened.incrementAndGet()
          summon[AsyncOperations].sleep(100)
          if number % 2 == 1 then throw new java.io.IOException(s"not at $number")
          s"$key$number"
        }
        def failing() =
          val all = List.fill(3)(Future(use(pool, "s")))
          all.map(_.awaitResult).map(_.failed.map(_.getMessage).getOrElse("opened"))
        assertEquals(failing(), List.fill(3)("not at 1"))
        assertEquals(use(pool, "s"), ("s2", false))
        assertEquals(use(pool, "s", keep = false), ("s2", true))
        // Nor does the failure of an earlier one fail those who ask later.
        assertEquals(failing(), List.fill(3)("not at 3"))
        assertEquals(use(pool, "s"), ("s4", false))
  }

  test("those who wait for one that is not opened, as who was opening it is cancelled, open another") {
    Async.fromSync:
      Scope:
        val asked = Future.Promise[Unit]()
        val opened = java.util.concurrent.atomic.AtomicInteger(0)
        val pool = Pool[String, String](idle = 1.minute, kept = 8, capacity = many) { key =>
          val number = opened.incrementAndGet()
          if number == 1 then
            asked.complete(scala.util.Success(()))
            Future.Promise[Unit]().asFuture.await
          s"$key$number"
        }
        val first = Future(use(pool, "s"))
        asked.asFuture.await
        val waiting = List.fill(3)(Future(use(pool, "s")))
        summon[AsyncOperations].sleep(50)
        first.cancel()
        assertEquals(waiting.map(_.await._1).toSet, Set("s2"))
  }

  test("what has room for some is lent to that many at once, and the next who asks has another") {
    Async.fromSync:
      val log = Log()
      Scope:
        val pool = Pool[String, String](idle = 1.minute, kept = 4, capacity = _ => 2)(log.open)
        Scope:
          val leases = List.fill(5)(pool.lease("a"))
          assertEquals(leases.map(_.value), List("a1", "a1", "a2", "a2", "a3"))
          assertEquals(leases.map(_.reused), List(false, true, false, true, false))
          leases.foreach(_.keep())
        assertEquals(log.entries.count(_.startsWith("close")), 0)
        // One of two gives it back: there is room for one more, before any that waits is taken.
        Scope:
          val one = pool.lease("a")
          val held = Scope { val two = pool.lease("a"); two.keep(); two.value }
          val again = pool.lease("a")
          assertEquals((one.value, held, again.value), (one.value, one.value, one.value))
          one.keep()
          again.keep()
        assertEquals(log.entries.count(_.startsWith("close")), 0)
  }

  test("those who ask while one with room for some is opened have it between them, as many as it has room for") {
    Async.fromSync:
      Scope:
        val opened = java.util.concurrent.atomic.AtomicInteger(0)
        val pool = Pool[String, String](idle = 1.minute, kept = 8, capacity = _ => 2) { key =>
          summon[AsyncOperations].sleep(50)
          s"$key${opened.incrementAndGet()}"
        }
        val done = Future.Promise[Unit]()
        val all = (1 to 6).map { _ =>
          Future:
            Scope:
              val lease = pool.lease("a")
              lease.keep()
              done.asFuture.await
              lease.value
        }
        summon[AsyncOperations].sleep(400)
        done.complete(scala.util.Success(()))
        val values = all.map(_.await)
        // Three were opened, one after another, and each was lent to two.
        assertEquals(values.groupBy(identity).values.map(_.size).toList.sorted, List(2, 2, 2))
        assertEquals(opened.get(), 3)
  }

  test("one that waits while another opens, and is cancelled, leaves the pool as it was") {
    Async.fromSync:
      Scope:
        val gate = Future.Promise[Unit]()
        val asked = Future.Promise[Unit]()
        val opened = java.util.concurrent.atomic.AtomicInteger(0)
        val pool = Pool[String, String](idle = 1.minute, kept = 8, capacity = many) { key =>
          asked.complete(scala.util.Success(()))
          gate.asFuture.await
          s"$key${opened.incrementAndGet()}"
        }
        val opening = Future(use(pool, "s"))
        asked.asFuture.await
        val waiting = Future(use(pool, "s"))
        summon[AsyncOperations].sleep(50)
        waiting.cancel()
        val cancelled = waiting.awaitResult.isFailure
        assert(cancelled)
        gate.complete(scala.util.Success(()))
        assertEquals(opening.await, ("s1", false))
        assertEquals(use(pool, "s"), ("s1", true))
        assertEquals(use(pool, "s"), ("s1", true))
  }

  test("what is lent as the pool's scope ends is closed by then, and giving it back afterwards does nothing") {
    Async.fromSync:
      val log = Log()
      Scope:
        val outer = summon[Scope]
        Scope:
          val pool = Pool[String, String](idle = 1.minute, kept = 2)(log.open)
          pool.lease("a")(using outer).keep()
          pool.lease("b")(using outer)
        log.add("the pool's scope has ended")
      val (before, after) = log.entries.span(_ != "the pool's scope has ended")
      assertEquals(before.toSet, Set("open a1", "open b2", "close b2", "close a1"))
      assertEquals(after.size, 1)
  }

  test("what is being opened as the pool's scope ends is waited for, and closed by then") {
    Async.fromSync:
      val log = Log()
      val asked = Future.Promise[Unit]()
      val gate = Future.Promise[Unit]()
      Async.group:
        // Of the group, which outlasts the pool's scope.
        def apart[A](body: Async ?=> A): Future[A] = Future(body)
        val asking = Scope:
          val pool = Pool[String, String](idle = 1.minute, kept = 2) { key =>
            val made = log.open(key)
            asked.complete(scala.util.Success(()))
            gate.asFuture.await
            made
          }
          val asking = apart(use(pool, "a"))
          asked.asFuture.await
          apart { summon[AsyncOperations].sleep(100); gate.complete(scala.util.Success(())) }
          asking
        log.add("the pool's scope has ended")
        val refused = asking.awaitResult.isFailure
        assert(refused)
      assertEquals(log.entries, Vector("open a1", "close a1", "the pool's scope has ended"))
  }

  test("what is being closed by whoever gave it back, as the pool's scope ends, is closed by then") {
    Async.fromSync:
      val log = Log()
      val closing = Future.Promise[Unit]()
      Async.group:
        // Of the group, which outlasts the pool's scope.
        def apart[A](body: Async ?=> A): Future[A] = Future(body)
        Scope:
          val pool = Pool[String, String](idle = 1.minute, kept = 2) { key =>
            Scope.bracket(key) { _ =>
              closing.complete(scala.util.Success(()))
              summon[AsyncOperations].sleep(100)
              log.add(s"close $key")
            }
          }
          apart(use(pool, "a", keep = false))
          closing.asFuture.await
        log.add("the pool's scope has ended")
      assertEquals(log.entries, Vector("close a", "the pool's scope has ended"))
  }

  test("one that never opens is given up as the pool's scope ends, or as whoever asks for it is cancelled") {
    Async.fromSync:
      val log = Log()
      Async.group:
        // Of the group, which outlasts the pool's scope.
        def apart[A](body: Async ?=> A): Future[A] = Future(body)
        val left = Scope:
          val asked = List.fill(2)(Future.Promise[Unit]())
          val pool = Pool[String, String](idle = 1.minute, kept = 2) { key =>
            val made = log.open(key)
            asked(key.toInt).complete(scala.util.Success(()))
            Future.Promise[Unit]().asFuture.await
            made
          }
          val cancelled = apart(use(pool, "0"))
          asked(0).asFuture.await
          cancelled.cancel()
          val gone = cancelled.awaitResult.isFailure
          assert(gone)
          assertEquals(log.entries, Vector("open 01", "close 01"))
          val left = apart(use(pool, "1"))
          asked(1).asFuture.await
          left
        assertEquals(log.entries.drop(2), Vector("open 12", "close 12"))
        val refused = left.awaitResult
        assert(refused.failed.toOption.exists(_.isInstanceOf[IllegalStateException]), refused.toString)
  }
}
