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
      val pool = Buffers.open(16, 1, each = 2) { size => made += 1; ByteBuffer.allocate(size) }
      Scope:
        val held = pool.hold()
        assert(held.buffers(0) ne held.buffers(1))
        val another = Future(pool.lend(_.capacity()))
        gears.async.AsyncOperations.sleep(50)
        val early = another.poll()
        assert(early.isEmpty, "lent a second of one")
        another.cancel()
      assertEquals(pool.lend(_.capacity()), 16)
      assertEquals(made, 2)
    })
  }

  test("a set of which one buffer could not be made keeps the others, for the next who has it") {
    Async.fromSync(Scope {
      var made = 0
      var failing = true
      val pool = Buffers.open(16, 1, each = 2) { size =>
        if made == 1 && failing then throw new IllegalStateException("no memory")
        made += 1
        ByteBuffer.allocate(size)
      }
      val failed = scala.util.Try(Scope(pool.hold().all.size))
      assertEquals(failed.failed.map(_.getMessage), Success("no memory"))
      failing = false
      assertEquals(Scope(pool.hold().all.size), 2)
      assertEquals(made, 2)
    })
  }

  test("a set in use as its scope ends is another's once that is over, and is used no more") {
    Async.fromSync(Scope {
      val pool = Buffers.open(16, 1)(ByteBuffer.allocate)
      val held = Scope:
        val held = pool.hold()
        held.enter()
        held
      intercept[ClosedChannelException](held.enter())
      val next = Future(pool.lend(identity))
      gears.async.AsyncOperations.sleep(50)
      val early = next.poll()
      assert(early.isEmpty, "lent while it was in use")
      held.buffers(0).position(3)
      held.leave()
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
      opened.complete(Success(Buffers.open(16, count)(ByteBuffer.allocate)))
      end.asFuture.await
    })
    val pool = opened.asFuture.await

  test("a pool whose scope ends waits for what is in use, and lends no more: who waited for a set is told") {
    Async.fromSync:
      val own = PoolOfItsOwn(2)
      val pool = own.pool
      Scope:
        val (one, other) = (pool.hold(), pool.hold())
        one.enter()
        other.enter()
        val waiter = Future(pool.lend(_.capacity()))
        gears.async.AsyncOperations.sleep(50)
        own.end.complete(Success(()))
        gears.async.AsyncOperations.sleep(50)
        // Both have ended at once, whichever is waited for.
        intercept[ClosedChannelException](one.enter())
        intercept[ClosedChannelException](other.enter())
        one.leave()
        gears.async.AsyncOperations.sleep(50)
        val early = own.ended.poll()
        assert(early.isEmpty, "closed with a set in use")
        other.leave()
        own.ended.await
        val told = waiter.awaitResult
        assert(told.failed.toOption.exists(_.isInstanceOf[ClosedChannelException]), told.toString)
      intercept[ClosedChannelException](pool.lend(_.capacity()))
  }

  test("a pool that ends as a buffer of it is being made waits for whoever that is for, and lends no more") {
    Async.fromSync(Scope {
      // Ended from within the making of a buffer, which is when there is none yet that is in use.
      var ending: () => Boolean = () => false
      var over = false
      val pool = Buffers.open(16, 1) { size =>
        over = ending()
        ByteBuffer.allocate(size)
      }
      ending = () =>
        pool.sets.uses.end()
        pool.sets.uses.isOver
      val overInUse = pool.lend(_ => pool.sets.uses.isOver)
      assertEquals((over, overInUse), (false, false))
      assertEquals(pool.sets.uses.isOver, true)
      intercept[ClosedChannelException](pool.lend(_ => ()))
    })
  }

  test("a pool whose scope ends does not wait for what is only held") {
    Async.fromSync:
      val own = PoolOfItsOwn(1)
      Scope:
        val held = own.pool.hold()
        own.end.complete(Success(()))
        own.ended.await
        intercept[ClosedChannelException](held.enter())
  }
}
