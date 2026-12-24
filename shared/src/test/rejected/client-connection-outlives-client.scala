//> using scala 3.10.1
// A client gives a connection to a scope that goes on after the client's: its buffers are the client's.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.IpSocketAddress
import gears.async.streams.Scope
import gears.async.streams.net.{StreamClient, StreamServer}

def outer(open: (s: Scope^) => Async^ ?=> StreamClient[IpSocketAddress]^{s}, to: IpSocketAddress)(using Async^): Unit =
  Scope { (outer: Scope^) ?=>
    val connection = Scope { (inner: Scope^) ?=> open(inner).connect(to)(using outer) }
    connection.readOrNull(): Unit
  }
