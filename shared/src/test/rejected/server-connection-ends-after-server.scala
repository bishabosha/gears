//> using scala 3.10.1
// A server's connection is accepted in a scope that goes on after the server's, and used only while the server is
// there: it would be closed after the server's buffers are freed.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.*
import gears.async.streams.{Scope, StreamApp}
import gears.async.streams.net.{tcp, udp}

def served(at: IpSocketAddress)(using Io[IpStreams], StreamApp.IoSupport, Async^): Unit =
  Scope: (outer, _) ?=>
    Scope:
      val server = tcp.bind(at)
      server.accept()(using outer)
      ()
