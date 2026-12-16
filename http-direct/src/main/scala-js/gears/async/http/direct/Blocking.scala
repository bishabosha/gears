package gears.async.http.direct

import gears.async.Async

/** What blocks its thread: JavaScript has the one, and so it is run where it is asked for. */
private[direct] object Blocking:
  def apply[T](body: => T)(using Async): T = body
