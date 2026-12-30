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
        val apart = held.use(set => set(0) ne set(1))
        assert(apart)
        val another = Future(Scope(pool.hold().use(_(0).capacity())))
        gears.async.AsyncOperations.sleep(50)
        val early = another.poll()
        assert(early.isEmpty, "lent a second of one")
        another.cancel()
      assertEquals(Scope(pool.hold().use(_(0).capacity())), 16)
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

  /** A use of `held`, under way once this is made and until `done` is complete, by one who does not end with its scope.
    * `buffer` is the set's first.
    */
  private final class InUse(held: Held)(using Async.Spawn):
    private val begun = Future.Promise[ByteBuffer]()
    val done = Future.Promise[Unit]()
    val over = Future(held.use { set =>
      begun.complete(Success(set(0)))
      done.asFuture.await
    })
    val buffer = begun.asFuture.await

  test("a set in use as its scope ends is another's once that is over, and is used no more") {
    Async.fromSync(Scope {
      val outside = summon[Async.Spawn]
      val pool = Buffers.open(16, sets = 1, perSet = 1)(ByteBuffer.allocate)
      val (held, use) = Scope:
        val held = pool.hold()
        (held, InUse(held)(using outside))
      intercept[ClosedChannelException](held.use(_ => ()))
      val next = Future(Scope(pool.hold().use(_(0))))
      gears.async.AsyncOperations.sleep(50)
      val early = next.poll()
      assert(early.isEmpty, "lent while it was in use")
      use.buffer.position(3)
      use.done.complete(Success(()))
      val lent = next.await
      assert(lent eq use.buffer)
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
        val (ofOne, ofOther) = (InUse(one), InUse(other))
        val waiter = Future(Scope(pool.hold().use(_(0).capacity())))
        gears.async.AsyncOperations.sleep(50)
        own.end.complete(Success(()))
        gears.async.AsyncOperations.sleep(50)
        // Both have ended at once, whichever is waited for.
        intercept[ClosedChannelException](one.use(_ => ()))
        intercept[ClosedChannelException](other.use(_ => ()))
        ofOne.done.complete(Success(()))
        gears.async.AsyncOperations.sleep(50)
        val early = own.ended.poll()
        assert(early.isEmpty, "closed with a set in use")
        ofOther.done.complete(Success(()))
        own.ended.await
        val told = waiter.awaitResult
        assert(told.failed.toOption.exists(_.isInstanceOf[ClosedChannelException]), told.toString)
      intercept[ClosedChannelException](Scope(pool.hold().use(_(0).capacity())))
  }

  test("a pool whose scope ends waits for what is lent for a call, and lends no more: who waited is told") {
    Async.fromSync:
      val own = PoolOfItsOwn(1)
      val pool = own.pool
      val (lent, done) = (Future.Promise[Unit](), Future.Promise[Unit]())
      val call = Future(pool.lend { set =>
        lent.complete(Success(()))
        done.asFuture.await
        set(0).capacity()
      })
      lent.asFuture.await
      val waiter = Future(pool.lend(_(0).capacity()))
      gears.async.AsyncOperations.sleep(50)
      own.end.complete(Success(()))
      gears.async.AsyncOperations.sleep(50)
      val early = own.ended.poll()
      assert(early.isEmpty, "closed with a set lent")
      done.complete(Success(()))
      own.ended.await
      assertEquals(call.await, 16)
      val told = waiter.awaitResult
      assert(told.failed.toOption.exists(_.isInstanceOf[ClosedChannelException]), told.toString)
      intercept[ClosedChannelException](pool.lend(_(0).capacity()))
  }

  test("a pool whose scope ends does not wait for what is only held") {
    Async.fromSync:
      val own = PoolOfItsOwn(1)
      Scope:
        val held = own.pool.hold()
        own.end.complete(Success(()))
        own.ended.await
        intercept[ClosedChannelException](held.use(_ => ()))
  }
}
