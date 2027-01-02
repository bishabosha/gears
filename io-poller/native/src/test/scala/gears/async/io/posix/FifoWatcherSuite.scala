package gears.async.io
package posix

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import scala.scalanative.unsafe.*

/** What the watcher does with what it saw, where the watches changed while it looked. */
class FifoWatcherSuite extends munit.FunSuite {

  test("a watch begun while the watcher was looking is not ended by what it saw before") {
    val looking = new CountDownLatch(1)
    val mayEnd = new CountDownLatch(1)
    @volatile var looks = 0
    // The first look at the descriptor finds bytes, and takes until the test says. Any later one finds its end.
    val watcher = new FifoWatcher((fds, count, ready) => {
      for i <- 0 until count do ready(i) = 0
      if count == 1 then
        Thread.sleep(1)
        0
      else
        looks += 1
        if looks == 1 then
          looking.countDown()
          mayEnd.await(10, TimeUnit.SECONDS)
          ready(1) = FifoSelect.Ended + 1
        else ready(1) = FifoSelect.Ended
        1
    })
    val owner = new Object
    val told = new CountDownLatch(1)
    watcher.watch(1000, owner, () => ())
    val begun = looking.await(10, TimeUnit.SECONDS)
    assert(begun, "the watcher looks")
    // The bytes were read meanwhile, and the next read waits: for the end, which only the watcher sees.
    watcher.watch(1000, owner, () => told.countDown())
    mayEnd.countDown()
    val ended = told.await(5, TimeUnit.SECONDS)
    assert(ended, "the read that waits is told of the end")
  }
}
