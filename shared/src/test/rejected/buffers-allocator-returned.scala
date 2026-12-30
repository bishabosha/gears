//> using scala 3.10.1
// A pool of the platform's buffers, whose memory is the scope's, is returned from it.
package gears.async.streams

import language.experimental.captureChecking

import gears.async.*

def pooled(using support: StreamApp.IoSupport, a: Async^): Unit =
  val pool = Scope(Buffers.open(8192, sets = 2, perSet = 1)(support.buffers()))
  println(pool.sets)
