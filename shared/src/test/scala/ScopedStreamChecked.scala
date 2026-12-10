import gears.async.Async
import gears.async.AsyncOperations.sleep
import gears.async.default.given
import gears.async.streams.Resource
import gears.async.streams.Stream

import java.util.concurrent.atomic.AtomicInteger

import language.experimental.captureChecking
import munit.Assertions.*

/** What capture checked code may do with what is lent to it, a resource's value and a stream's element, and that it is
  * released when the code is done: run by `ScopedStreamBehavior`, which is not capture checked itself, as
  * `Async.fromSync` does not yet pass the checker. What such code may not do does not compile: those cases are in
  * `shared/src/test/rejected`.
  */
object ScopedStreamChecked {
  private class Connections:
    val open = AtomicInteger(0)
    val most = AtomicInteger(0)
    val ids = AtomicInteger(0)

    final class Connection(val id: Int):
      @volatile private var closed = false
      def read(): Int =
        if closed then throw new IllegalStateException(s"connection $id read after it was closed")
        id
      def close(): Unit =
        closed = true
        open.decrementAndGet()

    val resource: Resource[Connection] = Resource.bracket {
      most.accumulateAndGet(open.incrementAndGet(), math.max)
      Connection(ids.incrementAndGet())
    }(_.close())

  private final class Server(val first: Connections#Connection^, val second: Connections#Connection^):
    def serve(): Int = first.read() + second.read()

  def used(using Async^): Unit =
    val conns = Connections()
    assertEquals(conns.resource.use(c => c.read()), 1)
    assertEquals(conns.open.get(), 0)
    // A resource made of two, each lent to the block that makes it.
    val server: Resource[Server] = Resource(Server(conns.resource.acquire(), conns.resource.acquire()))
    assertEquals(server.use(s => s.serve()), 5)
    assertEquals(conns.open.get(), 0)

  def streamed(using Async^): Unit =
    val conns = Connections()
    val six: Stream[Resource[conns.Connection]] = Stream.apply(Seq.fill(6)(conns.resource)*)
    val sum = AtomicInteger(0)
    six.scoped
      .filter(c => c.id != 2)
      .parEvalMap(3) { c =>
        sleep(20)
        c.read() // not after its close: that throws
      }
      .sink(n => sum.addAndGet(n))
      .foreachDrop
    assertEquals(sum.get(), 1 + 3 + 4 + 5 + 6)
    assertEquals(conns.open.get(), 0)
    assert(conns.most.get() <= 4, s"more were open at once than are worked on: ${conns.most.get()}")
    // What a stream made of an element emits is the element's, while that stream runs.
    val lines = Stream.resource(conns.resource).flatMap(c => Stream(1, 2, 3).map(i => c.read() * 100 + i)).runToList
    assertEquals(lines, List(701, 702, 703))
    assertEquals(conns.open.get(), 0)
    // The same of several at once, as a server's connections are: each is kept until its stream has ended.
    val replies = six.scoped.parFlatMap(3)(c => Stream(1, 2).evalMap { i => sleep(10); c.read() * 0 + i }).runToList
    assertEquals(replies.sorted, List(1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2))
    assertEquals(conns.open.get(), 0)

}
