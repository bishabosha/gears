//> using scala 3.10.1
// A datagram client's socket is opened in a scope that goes on after the client's, and used only while the client is
// there: it would be closed after the client's buffers are freed.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.*
import gears.async.streams.{Scope, StreamApp}
import gears.async.streams.net.{tcp, udp}

def connected(remote: IpSocketAddress)(using Io[IpDatagrams], StreamApp.IoSupport, Async^): Unit =
  Scope: (outer, _) ?=>
    Scope:
      val client = udp.client()
      client.connect(remote)(using outer)
      ()
