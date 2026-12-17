package gears.async.http.direct

import gears.async.Async
import gears.async.io.Io

/** What a backend is asked for, for what blocks to be run by it: nothing, where there is the one thread. */
type BlockingOps = gears.async.io.Interface

/** What blocks its thread: JavaScript has the one, and so it is run where it is asked for. */
private[direct] object Blocking:
  def apply[T](body: => T)(using io: Io[BlockingOps], async: Async): T = body
