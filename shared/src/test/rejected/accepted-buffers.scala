//> using scala 3.10.1
// The control: a pool of buffers, and a set held of it, used as they may be. This one compiles.
package gears.async.streams

import language.experimental.captureChecking
import language.experimental.separationChecking

import gears.async.*

def pooled(using support: StreamApp.IoSupport, a: Async^): Unit =
  Scope:
    val pool = Buffers.open(8192, sets = 2, perSet = 1)(support.buffers())
    println(Scope(pool.hold().use(_(0).capacity())))
