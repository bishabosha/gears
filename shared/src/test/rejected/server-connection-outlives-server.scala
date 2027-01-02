//> using scala 3.10.1
// A server gives a connection to a scope that goes on after the server's: its buffers are the server's.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.*
import gears.async.streams.{Scope, StreamApp}
import gears.async.streams.net.{tcp, udp}

def served(at: IpSocketAddress)(using Io[IpStreams], StreamApp.IoSupport, Async^): Unit =
  Scope:
    val connection = Scope(tcp.bind(at).accept())
    connection.readOrNull(): Unit
