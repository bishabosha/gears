//> using scala 3.10.1
// A server gives a connection to a scope that goes on after the server's: its buffers are the server's.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.IpSocketAddress
import gears.async.streams.Scope
import gears.async.streams.net.{StreamClient, StreamServer}

def outer(serve: (s: Scope^) => Async^ ?=> StreamServer^{s})(using Async^): Unit =
  Scope { (outer: Scope^, _: Async.Spawn^) ?=>
    val connection = Scope { (inner: Scope^, _: Async.Spawn^) ?=> serve(inner).accept()(using outer) }
    connection.readOrNull(): Unit
  }
