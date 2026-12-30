package gears.async.streams

import gears.async.Async
import gears.async.Future
import gears.async.default.given
import gears.async.io.ClosedChannelException

import java.nio.ByteBuffer
import scala.util.Success

class HeldBuffersBehavior extends munit.FunSuite {

  test("a set has its buffers together, and is one of the pool's count") {
    Async.fromSync(Scope {
      var made = 0
      val pool = Buffers.open(16, sets = 1, perSet = 2) { size => made += 1; ByteBuffer.allocate(size) }
      Scope:
        val held = pool.hold()
        assert(held.buffers(0) ne held.buffers(1))
        val another = Future(Scope(pool.hold().buffers(0).capacity()))
        gears.async.AsyncOperations.sleep(50)
        val early = another.poll()
        assert(early.isEmpty, "lent a second of one")
        another.cancel()
      assertEquals(Scope(pool.hold().buffers(0).capacity()), 16)
      assertEquals(made, 2)
    })
  }

  test("a set is lent whole for one call, and is the pool's again after it, also when that fails") {
    Async.fromSync(Scope {
      var made = 0
      val pool = Buffers.open(16, sets = 1, perSet = 2) { size => made += 1; ByteBuffer.allocate(size) }
      val sizes = pool.lend: held =>
        held.buffers(0).position(3)
        (held.buffers.size, held.buffers(0) ne held.buffers(1))
      assertEquals(sizes, (2, true))
      val failed = scala.util.Try(pool.lend(_ => throw new IllegalStateException("its user's")))
      assertEquals(failed.failed.map(_.getMessage), Success("its user's"))
      assertEquals(pool.lend(_.buffers(0).position()), 0)
      assertEquals(made, 2)
    })
  }

  test("a set in use as its scope ends is another's once that is over, and is used no more") {
    Async.fromSync(Scope {
      val pool = Buffers.open(16, sets = 1, perSet = 1)(ByteBuffer.allocate)
      val held = Scope:
        val held = pool.hold()
        held.uses.enter()
        held
      intercept[ClosedChannelException](held.use(()))
      val next = Future(Scope(pool.hold().buffers(0)))
      gears.async.AsyncOperations.sleep(50)
      val early = next.poll()
      assert(early.isEmpty, "lent while it was in use")
      held.buffers(0).position(3)
      held.uses.leave()
      val lent = next.await
      assert(lent eq held.buffers(0))
      assertEquals(lent.position(), 0)
    })
  }

  /** A pool in a scope of its own, which ends when `end` is complete: `ended` is then complete too, once it has. */
  private final class PoolOfItsOwn(count: Int)(using Async.Spawn):
    private val opened = Future.Promise[Buffers]()
    val end = Future.Promise[Unit]()
    val ended = Future(Scope {
      opened.complete(Success(Buffers.open(16, sets = count, perSet = 1)(ByteBuffer.allocate)))
      end.asFuture.await
    })
    val pool = opened.asFuture.await

  test("a pool whose scope ends waits for what is in use, and lends no more: who waited for a set is told") {
    Async.fromSync:
      val own = PoolOfItsOwn(2)
      val pool = own.pool
      Scope:
        val (one, other) = (pool.hold(), pool.hold())
        one.uses.enter()
        other.uses.enter()
        val waiter = Future(Scope(pool.hold().buffers(0).capacity()))
        gears.async.AsyncOperations.sleep(50)
        own.end.complete(Success(()))
        gears.async.AsyncOperations.sleep(50)
        // Both have ended at once, whichever is waited for.
        intercept[ClosedChannelException](one.use(()))
        intercept[ClosedChannelException](other.use(()))
        one.uses.leave()
        gears.async.AsyncOperations.sleep(50)
        val early = own.ended.poll()
        assert(early.isEmpty, "closed with a set in use")
        other.uses.leave()
        own.ended.await
        val told = waiter.awaitResult
        assert(told.failed.toOption.exists(_.isInstanceOf[ClosedChannelException]), told.toString)
      intercept[ClosedChannelException](Scope(pool.hold().buffers(0).capacity()))
  }

  test("a pool whose scope ends does not wait for what is only held") {
    Async.fromSync:
      val own = PoolOfItsOwn(1)
      Scope:
        val held = own.pool.hold()
        own.end.complete(Success(()))
        own.ended.await
        intercept[ClosedChannelException](held.use(()))
  }
}
