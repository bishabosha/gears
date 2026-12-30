//> using scala 3.10.1
// A pool of the platform's buffers, whose memory is the scope's, is returned from it.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Buffers, Scope, StreamApp}

def pooled(using support: StreamApp.IoSupport, a: Async^): Unit =
  val pool = Scope(Buffers.open(8192, 2)(support.buffers()))
  println(pool.count)
