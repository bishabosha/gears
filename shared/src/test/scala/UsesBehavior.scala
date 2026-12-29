package gears.async

import gears.async.default.given

import scala.util.Success

class UsesBehavior extends munit.FunSuite {

  test("the last use to be over after the end does what was asked for, once") {
    val uses = Uses()
    var done = 0
    val doing: () => Unit = () => done += 1
    uses.whenUnused(doing)
    assert(uses.enter() && uses.enter())
    uses.leave()
    uses.leave() // none is under way, and it has not ended
    assertEquals((done, uses.isOver), (0, false))
    assert(uses.enter())
    uses.end()
    uses.end()
    assert(!uses.enter())
    assertEquals((done, uses.isOver), (0, false))
    uses.leave()
    assertEquals((done, uses.isOver), (1, true))
    uses.end()
    uses.whenUnused(doing) // asked for late: at once
    assertEquals(done, 2)
  }

  test("the end of what nobody uses does what was asked for") {
    val uses = Uses()
    var done = 0
    uses.whenUnused(() => done += 1)
    uses.end()
    assertEquals((done, uses.isOver, uses.enter()), (1, true, false))
  }

  test("what takes turns and is closed: who has the turn goes on, and who waits for one is told") {
    Async.fromSync:
      val uses = Uses()
      val turn = Semaphore(1)
      val go = Future.Promise[Unit]()
      def taking(body: => String)(using Async) = turn.withPermit(uses.use(body)("ended"))
      val first = Future(taking { go.asFuture.await; "done" })
      AsyncOperations.sleep(50)
      val next = Future(taking("begun"))
      val closing = Future(uses.close())
      AsyncOperations.sleep(50)
      val early = (next.poll(), closing.poll())
      assertEquals(early, (None, None))
      assert(uses.isEnded)
      go.complete(Success(()))
      closing.await
      assertEquals((first.await, next.await), ("done", "ended"))
  }

  test("closing waits for the last use, whoever closes") {
    Async.fromSync:
      val uses = Uses()
      assert(uses.enter())
      val closing = List.fill(2)(Future(uses.close()))
      AsyncOperations.sleep(50)
      val early = closing.exists(_.poll().isDefined)
      assert(!early, "closed while it was in use")
      uses.leave()
      assertEquals(closing.map(_.awaitResult), List.fill(2)(Success(())))
      uses.close()
  }

  test("uses that begin as it is ended are over before what waits for them is done") {
    Async.fromSync:
      for _ <- 1 to 200 do
        val uses = Uses()
        val inside = java.util.concurrent.atomic.AtomicInteger(0)
        val done = Future.Promise[Int]()
        uses.whenUnused(() => done.complete(Success(inside.get())))
        val users = List.fill(4):
          Future:
            var begun = 0
            while begun < 1000 && uses.enter() do
              inside.incrementAndGet()
              begun += 1
              inside.decrementAndGet()
              uses.leave()
        uses.end()
        assertEquals(done.await, 0)
        users.foreach(_.await)
  }
}
