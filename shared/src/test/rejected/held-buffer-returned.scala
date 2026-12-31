//> using scala 3.10.1
// A buffer of a held set is what the scope it was held in ends with.
package gears.async.streams

import language.experimental.captureChecking

import gears.async.*

def test(using support: StreamApp.IoSupport, a: Async^): Int =
  val buffer = Scope(Buffers.open(8192, sets = 2, perSet = 1)(support.buffers()).hold()(0))
  buffer.position()
