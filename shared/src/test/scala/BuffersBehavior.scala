package gears.async.streams

import gears.async.Async
import gears.async.AsyncOperations.sleep
import gears.async.CancelSource
import gears.async.Future
import gears.async.default.given

import java.nio.ByteBuffer
import scala.util.Success

class BuffersBehavior extends munit.FunSuite {

  test(
    "a borrowed buffer is one the pool was given to make, of its size, and cleared; given back, it is borrowed next"
  ) {
    Async.fromSync(Scope {
      var made = 0
      val buffers = Buffers.open(64, sets = 2, perSet = 1) { capacity => made += 1; ByteBuffer.allocate(capacity) }
      var first: ByteBuffer | Null = null
      Scope {
        val buf = buffers.hold()(0)
        assertEquals((buf.position(), buf.limit(), buf.capacity()), (0, 64, 64))
        buf.put(1.toByte).flip() // left as a read or a write leaves it
        first = buf
      }
      Scope {
        val buf = buffers.hold()(0)
        assert(buf eq first)
        assertEquals((buf.position(), buf.limit()), (0, 64))
      }
      assertEquals(made, 1) // made when first wanted, and no more than are out at once
    })
  }

  test("no more than the pool's sets are out at once: the next borrower waits for one to be given back") {
    Async.fromSync(Scope {
      val buffers = Buffers.open(16, sets = 2, perSet = 1)(ByteBuffer.allocate)
      val release = Future.Promise[Unit]()
      val held = Future.Promise[Unit]()
      val holder = Future(Scope {
        val (a, b) = (buffers.hold()(0), buffers.hold()(0))
        assert(a ne b)
        held.complete(Success(()))
        release.asFuture.await
      })
      held.asFuture.await
      val waiter = Future(Scope { buffers.hold()(0); "borrowed" })
      sleep(50)
      assert(waiter.poll().isEmpty, "borrowed a third of two")
      release.complete(Success(()))
      assertEquals(waiter.await, "borrowed")
      holder.await
    })
  }

  test("a borrower that is cancelled while it waits leaves the pool as it was") {
    Async.fromSync(Scope {
      val buffers = Buffers.open(16, sets = 1, perSet = 1)(ByteBuffer.allocate)
      val release = Future.Promise[Unit]()
      val held = Future.Promise[Unit]()
      val holder = Future(Scope { buffers.hold()(0); held.complete(Success(())); release.asFuture.await })
      held.asFuture.await
      val waiter = Future(Scope { buffers.hold()(0); () })
      sleep(50)
      waiter.cancel()
      val held1 = waiter.awaitResult.isFailure
      assert(held1)
      release.complete(Success(()))
      holder.await
      assertEquals(Scope(buffers.hold()(0).capacity()), 16)
    })
  }

  test("a buffer that could not be made is not out: the next borrower makes it") {
    Async.fromSync(Scope {
      var failing = true
      val buffers = Buffers.open(16, sets = 1, perSet = 1) { capacity =>
        if failing then throw new IllegalStateException("no memory")
        ByteBuffer.allocate(capacity)
      }
      val failed = scala.util.Try(Scope(buffers.hold()(0).capacity()))
      assertEquals(failed.failed.map(_.getMessage), Success("no memory"))
      failing = false
      val next = Future(Scope(buffers.hold()(0).capacity()))
      for _ <- 1 to 100 if next.poll().isEmpty do sleep(10)
      val made = next.poll()
      next.cancel()
      assertEquals(made, Some(Success(16)))
    })
  }

  test("a set has its buffers together, and is one of the pool's count") {
    Async.fromSync(Scope {
      var made = 0
      val pool = Buffers.open(16, sets = 1, perSet = 2) { size => made += 1; ByteBuffer.allocate(size) }
      Scope:
        val held = pool.hold()
        val apart = held(0) ne held(1)
        assert(apart)
        val another = Future(Scope(pool.hold()(0).capacity()))
        gears.async.AsyncOperations.sleep(50)
        val early = another.poll()
        assert(early.isEmpty, "lent a second of one")
        another.cancel()
      assertEquals(Scope(pool.hold()(0).capacity()), 16)
      assertEquals(made, 2)
    })
  }

  test("a set is lent whole for one call, and is the pool's again after it, also when that fails") {
    Async.fromSync(Scope {
      var made = 0
      val pool = Buffers.open(16, sets = 1, perSet = 2) { size => made += 1; ByteBuffer.allocate(size) }
      val apart = pool.lend: set =>
        set(0).position(3)
        set(0) ne set(1)
      assert(apart)
      val failed = scala.util.Try(pool.lend(_ => throw new IllegalStateException("its user's")))
      assertEquals(failed.failed.map(_.getMessage), Success("its user's"))
      assertEquals(pool.lend(_(0).position()), 0)
      assertEquals(made, 2)
    })
  }

  private def pool()(using Scope, Async): Buffers = Buffers.open(16, sets = 1, perSet = 1)(ByteBuffer.allocate)

  test("a set is held by any scope within the pool's, however it is come by") {
    Async.fromSync(Scope {
      val own = pool()
      def holds()(using Async): Int = Scope(own.hold()(0).capacity)
      assertEquals(holds(), 16)
      assertEquals(Future(Future(holds()).await).await, 16)
      assertEquals(Async.group(Future(holds()).await), 16)
      assertEquals(gears.async.uninterruptible(holds()), 16)
      assertEquals(gears.async.uninterruptible(Async.group(Future(holds()).await)), 16)
      assertEquals(CancelSource().signal.interrupts(holds()), Some(16))
      assertEquals(Scope(Scope.extend(Scope.extend(own.hold()))(0).capacity), 16)
      assertEquals(Stream(1, 2).parEvalMap(2)(_ => holds()).runToList, List(16, 16))
    })
  }

  test("what is done as a scope ends may hold a set of a pool that is there still") {
    var held = 0
    Async.fromSync(Scope {
      val own = pool()
      Scope.defer { held = held + Scope(own.hold()(0).capacity) }
      Scope { Scope.defer { held = held + Scope(own.hold()(0).capacity) } }
    })
    assertEquals(held, 32)
  }

  test("a pool that ends with a set held still stops its holder, takes the set back, and says so") {
    Async.fromSync:
      val order = java.util.concurrent.ConcurrentLinkedQueue[String]()
      Scope { (longer, _) ?=>
        var stray: Buffers.Set | Null = null
        val ended = scala.util.Try(Scope {
          Scope.defer { order.add("freed"): Unit }
          val set = pool().hold()(using longer)
          set.closedBy(using longer) { order.add("stopped"): Unit }
          assertEquals(set(0).capacity, 16)
          stray = set
        })
        assert(ended.failed.toOption.exists(_.isInstanceOf[IllegalStateException]), s"the pool's end: $ended")
        assertEquals(order.toArray.toList, List[AnyRef]("stopped", "freed"))
        val used = scala.util.Try(stray.nn(0))
        assert(used.failed.toOption.exists(_.isInstanceOf[java.io.IOException]), s"used: $used")
      }
      assertEquals(order.size, 2) // and its own scope gives nothing back again
  }

  test("a pool that ends with sets held still stops each holder, also where stopping one fails") {
    Async.fromSync:
      val order = java.util.concurrent.ConcurrentLinkedQueue[String]()
      Scope { (longer, _) ?=>
        val ended = scala.util.Try(Scope {
          Scope.defer { order.add("freed"): Unit }
          val own = Buffers.open(16, sets = 3, perSet = 1)(ByteBuffer.allocate)
          for at <- 1 to 3 do
            own
              .hold()(using longer)
              .closedBy(using longer):
                order.add("stopped")
                if at == 2 then throw new java.io.IOException("not this one")
        })
        val failure = ended.failed.toOption
        assert(failure.exists(_.isInstanceOf[IllegalStateException]), s"the pool's end: $ended")
        assertEquals(failure.toList.flatMap(_.getSuppressed.toList.map(_.getMessage)), List("not this one"))
        assertEquals(order.toArray.toList, List[AnyRef]("stopped", "stopped", "stopped", "freed"))
      }
  }

  test("whoever says how it is stopped once its pool has ended is told there is nothing to stop") {
    Async.fromSync:
      Scope { (longer, _) ?=>
        var stray: Buffers.Set | Null = null
        val ended = scala.util.Try(Scope { stray = pool().hold()(using longer) })
        assert(ended.failed.toOption.exists(_.isInstanceOf[IllegalStateException]), s"the pool's end: $ended")
        val late = scala.util.Try(stray.nn.closedBy(()))
        assert(late.failed.toOption.exists(_.isInstanceOf[java.io.IOException]), s"late: $late")
      }
  }

  test("a pool that ends takes back a set that is held by a future nothing else waits for, which then fails") {
    Async.fromSync(Scope {
      val holding = Future.Promise[Unit]()
      var left: Future[Unit] | Null = null
      val ended = scala.util.Try(Scope {
        val own = pool()
        val using = Future {
          Scope {
            val set = own.hold()
            holding.complete(Success(()))
            sleep(50)
            set(0).put(1.toByte): Unit
          }
        }
        using.unlink()
        left = using
        holding.asFuture.await
      })
      assert(ended.failed.toOption.exists(_.isInstanceOf[IllegalStateException]), s"the pool's end: $ended")
      val used = left.nn.awaitResult
      assert(used.failed.toOption.exists(_.isInstanceOf[java.io.IOException]), s"used: $used")
    })
  }

  test("a pool that ends waits for what is lent for a call, and lends nothing from then on") {
    Async.fromSync(Scope { (_, going) ?=>
      val order = java.util.concurrent.ConcurrentLinkedQueue[String]()
      val lent = Future.Promise[Unit]()
      val pool = Scope {
        Scope.defer { order.add("freed"): Unit }
        val pool = Buffers.open(16, sets = 1, perSet = 1)(ByteBuffer.allocate)
        // Work of the longer scope's, which the pool's scope does not end.
        Future(pool.lend { _ => lent.complete(Success(())); sleep(50); order.add("used"): Unit })(using
          going,
          going
        ): Unit
        lent.asFuture.await
        Future(pool.lend(_ => order.add("lent late"): Unit))(using going, going): Unit // waits for the set that is out
        pool
      }
      assertEquals(order.toArray.toList, List[AnyRef]("used", "freed"))
      val late = scala.util.Try(pool.lend(_(0).capacity))
      assert(late.failed.toOption.exists(_.isInstanceOf[java.io.IOException]), s"lent: $late")
    })
  }
}
