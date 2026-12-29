package gears.async.streams

import gears.async.Async
import gears.async.Future
import gears.async.default.given
import gears.async.io.ClosedChannelException

import java.nio.ByteBuffer
import scala.util.Success

class HeldBuffersBehavior extends munit.FunSuite {

  test("a set has its buffers together, and is one of the pool's count") {
    Async.fromSync:
      var made = 0
      val pool = Buffers(16, 1, each = 2) { size => made += 1; ByteBuffer.allocate(size) }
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
  }

  test("a set of which one buffer could not be made keeps the others, for the next who has it") {
    Async.fromSync:
      var made = 0
      var failing = true
      val pool = Buffers(16, 1, each = 2) { size =>
        if made == 1 && failing then throw new IllegalStateException("no memory")
        made += 1
        ByteBuffer.allocate(size)
      }
      val failed = scala.util.Try(Scope(pool.hold().all.size))
      assertEquals(failed.failed.map(_.getMessage), Success("no memory"))
      failing = false
      assertEquals(Scope(pool.hold().all.size), 2)
      assertEquals(made, 2)
  }

  test("a set in use as its scope ends is another's once that is over, and is used no more") {
    Async.fromSync:
      val pool = Buffers(16, 1)(ByteBuffer.allocate)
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
  }

  test("a pool that is closed waits for what is in use, and lends no more: who waited for a set is told") {
    Async.fromSync:
      val pool = Buffers(16, 2)(ByteBuffer.allocate)
      Scope:
        val (one, other) = (pool.hold(), pool.hold())
        one.enter()
        other.enter()
        val waiter = Future(pool.lend(_.capacity()))
        gears.async.AsyncOperations.sleep(50)
        val closing = Future(pool.close())
        gears.async.AsyncOperations.sleep(50)
        // Both have ended at once, whichever is waited for.
        intercept[ClosedChannelException](one.enter())
        intercept[ClosedChannelException](other.enter())
        one.leave()
        gears.async.AsyncOperations.sleep(50)
        val early = closing.poll()
        assert(early.isEmpty, "closed with a set in use")
        other.leave()
        closing.await
        val told = waiter.awaitResult
        assert(told.failed.toOption.exists(_.isInstanceOf[ClosedChannelException]), told.toString)
      pool.close() // once more, with nothing out
      intercept[ClosedChannelException](pool.lend(_.capacity()))
  }

  test("a pool is not closed while a buffer of it is being made, and lends none that was") {
    Async.fromSync:
      // Ended from within the making of a buffer, which is when there is none yet that is in use.
      var ending: () => Boolean = () => false
      var over = false
      val pool = Buffers(16, 1) { size =>
        over = ending()
        ByteBuffer.allocate(size)
      }
      ending = () =>
        pool.sets.uses.end()
        pool.sets.uses.isOver
      intercept[ClosedChannelException](pool.lend(_ => ()))
      assertEquals(over, false)
      assertEquals(pool.sets.uses.isOver, true)
  }

  test("a pool that is closed waits for what is in use, and not for what is only held") {
    Async.fromSync:
      val pool = Buffers(16, 1)(ByteBuffer.allocate)
      Scope:
        val held = pool.hold()
        pool.close()
        intercept[ClosedChannelException](held.enter())
  }
}
