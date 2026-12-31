//> using scala 3.10.1
// A client gives a connection to a scope that goes on after the client's: its buffers are the client's.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.*
import gears.async.streams.{Scope, StreamApp}
import gears.async.streams.net.{tcp, udp}

def asked(to: IpSocketAddress)(using Io[IpStreams], StreamApp.IoSupport, Async^): Unit =
  Scope:
    val connection = Scope(tcp.client().connect(to))
    connection.readOrNull(): Unit
