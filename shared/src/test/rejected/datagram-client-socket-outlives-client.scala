//> using scala 3.10.1
// A datagram client's socket, which uses the client's buffers, is kept beyond the scope the client was made in.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.*
import gears.async.streams.{Scope, StreamApp}
import gears.async.streams.net.udp

def connected(remote: IpSocketAddress)(using Io[IpDatagrams], StreamApp.IoSupport, Async^): Unit =
  Scope:
    val socket = Scope(udp.client().connect(remote))
    println(socket.peer)
