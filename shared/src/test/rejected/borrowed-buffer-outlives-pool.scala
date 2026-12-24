//> using scala 3.10.1
// A buffer is borrowed until the end of a scope that goes on after the one its pool is of.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.IpSocketAddress
import gears.async.streams.Scope
import gears.async.streams.net.{StreamClient, StreamServer}

def outer(serve: (s: Scope^) => Async^ ?=> StreamServer^{s})(using Async^): Unit =
  Scope { (outer: Scope^) ?=>
    val buffer = Scope { (inner: Scope^) ?=> serve(inner).buffers.borrow()(using outer) }
    buffer.clear(): Unit
  }
