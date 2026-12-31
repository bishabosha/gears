//> using scala 3.10.1
// A set of buffers is held until the end of a scope that goes on after the one its pool is of.
package gears.async.streams

import language.experimental.captureChecking

import gears.async.*

def outer(using support: StreamApp.IoSupport, a: Async^): Unit =
  Scope { (outer: Scope^, _: Async.Spawn^) ?=>
    val held = Scope { (inner: Scope^, _: Async.Spawn^) ?=> Buffers.open(8192, sets = 2, perSet = 1)(support.buffers()).hold()(using outer) }
    println(held.use(_(0).capacity()))
  }
