//> using scala 3.10.1
// A datagram socket is returned from the scope it was bound in.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.*
import gears.async.streams.{Scope, StreamApp}
import gears.async.streams.net.udp

def bound(using Io[IpDatagrams], StreamApp.IoSupport, Async^): Unit =
  val socket = Scope(udp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0)))
  println(socket.address)
