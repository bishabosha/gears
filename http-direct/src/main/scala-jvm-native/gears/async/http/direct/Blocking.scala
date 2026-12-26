package gears.async.http.direct

import gears.async.Async
import gears.async.io.Io
import gears.async.io.Slot

import scala.util.Failure
import scala.util.Success
import scala.util.Try

/** What a backend is asked for, for what blocks to be run by it: where there are threads, its blocking ops. */
type BlockingOps = gears.async.io.Blocking

/** What blocks its thread, run as a blocking op of the backend's (`io.ops.blocking`): off the threads that run the
  * program's futures, while whoever asked for it waits as gears code does. If that is cancelled before it has begun it
  * is not run, and if it is running it is interrupted, and waited for.
  */
private[direct] object Blocking:
  def apply[T](body: => T)(using io: Io[BlockingOps], async: Async): T =
    def run(): Try[T] =
      try Success(body)
      catch case e: Throwable => Failure(e)
    val slot = Slot[Try[T]]()
    io.perform(io.ops.blocking(() => run(), slot))
    slot.clear().get
