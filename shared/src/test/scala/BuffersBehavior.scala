package gears.async.streams

import gears.async.Async
import gears.async.AsyncOperations.sleep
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
}
