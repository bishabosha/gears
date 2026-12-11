import gears.async.*
import gears.async.AsyncOperations.*
import gears.async.default.given
import gears.async.streams.{Owned, Resource, Stream}

import java.util.concurrent.atomic.AtomicInteger

class OwnedBehavior extends munit.FunSuite {

  /** A block that releases, as a server's is: what is made in it and left open is closed when it is done. */
  private def within[T](body: (Resource.Owner, Async) ?=> T)(using Async): T = Resource(body).use(x => x)

  /** Something open already, which says how it was closed. */
  private def opened(n: Int, note: String => Unit)(using Resource.Owner): Owned[Int] =
    Owned(Resource.bracket(n)(_ => note(s"close $n")))(note(s"unused $n"))

  test("its use closes it when done, and it is used once") {
    Async.fromSync:
      var log = Vector.empty[String]
      within {
        val owned = opened(1, log :+= _)
        assertEquals(owned.use { n => log :+= s"use $n"; n + 1 }, 2)
        assertEquals(log, Vector("use 1", "close 1"))
        intercept[IllegalStateException](owned.use(identity))
      }
      assertEquals(log, Vector("use 1", "close 1")) // and not again with the block
  }

  test("one that is never used is closed with the block it was made in, and cannot be used after") {
    Async.fromSync:
      var log = Vector.empty[String]
      var kept: Owned[Int] | Null = null
      within {
        kept = opened(1, log :+= _)
        opened(2, log :+= _)
        assertEquals(log, Vector.empty)
      }
      assertEquals(log, Vector("unused 2", "unused 1"))
      intercept[IllegalStateException](kept.nn.use(identity))
  }

  test("one that is discarded is closed then, once") {
    Async.fromSync:
      var log = Vector.empty[String]
      within {
        val owned = opened(1, log :+= _)
        owned.discard()
        owned.discard()
        assertEquals(log, Vector("unused 1"))
        intercept[IllegalStateException](owned.use(identity))
      }
      assertEquals(log, Vector("unused 1"))
  }

  test("one acquired in a block is the block's: closed when that is released, and taken once") {
    Async.fromSync:
      var log = Vector.empty[String]
      within {
        val owned = opened(1, log :+= _)
        val taking = Resource { owned.acquire() + 1 } // nothing is taken until this is acquired
        assertEquals(log, Vector.empty)
        assertEquals(taking.use { n => log :+= s"use $n"; n }, 2)
        assertEquals(log, Vector("use 2", "close 1"))
        intercept[IllegalStateException](taking.use(identity))
        intercept[IllegalStateException](owned.use(identity))
      }
      assertEquals(log, Vector("use 2", "close 1")) // and not again with the block it was made in
  }

  test("one that was used cannot be acquired, nor one whose block has ended") {
    Async.fromSync:
      var log = Vector.empty[String]
      var kept: Owned[Int] | Null = null
      within {
        val owned = opened(1, log :+= _)
        owned.use(identity)
        intercept[IllegalStateException](Resource(owned.acquire()).use(identity))
        kept = opened(2, log :+= _)
      }
      intercept[IllegalStateException](Resource(kept.nn.acquire()).use(identity))
      assertEquals(log, Vector("close 1", "unused 2"))
  }

  test("a failing use closes it, and its failure is the one thrown") {
    Async.fromSync:
      var log = Vector.empty[String]
      within {
        val owned = opened(1, log :+= _)
        val e = intercept[IllegalStateException](owned.use(_ => throw IllegalStateException("boom")))
        assertEquals(e.getMessage, "boom")
        assertEquals(log, Vector("close 1"))
      }
  }

  test("a stream of them, each used by a parallel stage's work: open while it works, closed when it is done") {
    Async.fromSync:
      val open = AtomicInteger(0)
      val mostUsed = AtomicInteger(0)
      val inUse = AtomicInteger(0)
      val unused = AtomicInteger(0)
      val closedEarly = AtomicInteger(0)
      within {
        val accepted = Stream.withEmitter[Owned[Int]] { emit =>
          for n <- 1 to 6 do
            open.incrementAndGet()
            emit(Owned(Resource.bracket(n)(_ => open.decrementAndGet()))(unused.incrementAndGet()))
        }
        val served = accepted
          .parEvalMap(3) { owned =>
            owned.use { n =>
              mostUsed.accumulateAndGet(inUse.incrementAndGet(), math.max)
              sleep(30)
              if open.get() < inUse.get() then closedEarly.incrementAndGet()
              inUse.decrementAndGet()
              n
            }
          }
          .runToList
        assertEquals(served, List(1, 2, 3, 4, 5, 6))
        assertEquals(open.get(), 0)
      }
      assertEquals(mostUsed.get(), 3)
      assertEquals(closedEarly.get(), 0)
      assertEquals(unused.get(), 0)
  }

  test("those a stream emitted that were never used are closed with the block, however many were used before") {
    Async.fromSync:
      val closed = AtomicInteger(0)
      val unused = AtomicInteger(0)
      var emitted = 0
      within {
        val accepted = Stream.withEmitter[Owned[Int]] { emit =>
          for n <- 1 to 1000 do
            emitted += 1
            emit(Owned(Resource.bracket(n)(_ => closed.incrementAndGet()))(unused.incrementAndGet()))
        }
        // The first 500 are used, and the rest that were emitted taken and left.
        var seen = 0
        accepted.evalSink { owned =>
          seen += 1
          if seen <= 500 then owned.use(_ => ())
        }.foreachDrop
        assertEquals(closed.get(), 500)
        assertEquals(unused.get(), 0)
      }
      assertEquals(emitted, 1000)
      assertEquals(unused.get(), 500)
  }

  test("the stream made of one uses it for its run, and closes it when the run is over, whatever stage runs it") {
    Async.fromSync:
      var log = Vector.empty[String]
      def note(s: String) = synchronized { log :+= s }
      within {
        val accepted = Stream.withEmitter[Owned[Int]](emit => for n <- 1 to 2 do emit(opened(n, note)))
        val sessions =
          accepted.map(_.stream(n => Stream.withEmitter[String] { emit => sleep(20 * n); emit(s"served $n") }))
        val out = (Stream.evalSink(note("listening")) ++ sessions).parJoin(2).map { s => note(s); s }.runToList
        assertEquals(out, List("served 1", "served 2"))
      }
      assertEquals(log, Vector("listening", "served 1", "close 1", "served 2", "close 2"))
  }

  test("the stream made of one that is never run leaves it to be closed with the block") {
    Async.fromSync:
      var log = Vector.empty[String]
      within {
        opened(1, log :+= _).stream(n => Stream(n))
        assertEquals(log, Vector.empty)
      }
      assertEquals(log, Vector("unused 1"))
  }
}
