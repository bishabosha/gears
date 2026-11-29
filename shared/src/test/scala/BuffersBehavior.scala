import gears.async.Async
import gears.async.AsyncOperations.sleep
import gears.async.Future
import gears.async.default.given
import gears.async.streams.Resource
import gears.async.streams.net.Buffers

import java.nio.ByteBuffer
import scala.util.Success

class BuffersBehavior extends munit.FunSuite {

  test(
    "a borrowed buffer is one the pool was given to make, of its size, and cleared; given back, it is borrowed next"
  ) {
    Async.fromSync:
      var made = 0
      val buffers = Buffers(64, 2) { capacity => made += 1; ByteBuffer.allocate(capacity) }
      var first: ByteBuffer | Null = null
      buffers.borrowed.use { buf =>
        assertEquals((buf.position(), buf.limit(), buf.capacity()), (0, 64, 64))
        buf.put(1.toByte).flip() // left as a read or a write leaves it
        first = buf
      }
      buffers.borrowed.use { buf =>
        assert(buf eq first)
        assertEquals((buf.position(), buf.limit()), (0, 64))
      }
      assertEquals(made, 1) // made when first wanted, and no more than are out at once
  }

  test("no more than the pool's count are out at once: the next borrower waits for one to be given back") {
    Async.fromSync:
      val buffers = Buffers(16, 2)(ByteBuffer.allocate)
      val both = Resource:
        (buffers.borrowed.acquire(), buffers.borrowed.acquire())
      val release = Future.Promise[Unit]()
      val held = Future.Promise[Unit]()
      val holder = Future(both.use { (a, b) =>
        assert(a ne b)
        held.complete(Success(()))
        release.asFuture.await
      })
      held.asFuture.await
      val waiter = Future(buffers.borrowed.use(_ => "borrowed"))
      sleep(50)
      assert(waiter.poll().isEmpty, "borrowed a third of two")
      release.complete(Success(()))
      assertEquals(waiter.await, "borrowed")
      holder.await
  }

  test("a borrower that is cancelled while it waits leaves the pool as it was") {
    Async.fromSync:
      val buffers = Buffers(16, 1)(ByteBuffer.allocate)
      val release = Future.Promise[Unit]()
      val held = Future.Promise[Unit]()
      val holder = Future(buffers.borrowed.use { _ => held.complete(Success(())); release.asFuture.await })
      held.asFuture.await
      val waiter = Future(buffers.borrowed.use(_ => ()))
      sleep(50)
      waiter.cancel()
      assert(waiter.awaitResult.isFailure)
      release.complete(Success(()))
      holder.await
      assertEquals(buffers.borrowed.use(_.capacity()), 16)
  }
}
