//> using scala 3.10.1
// The stream of a datagram socket's packets is returned from the scope the socket was bound in.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.*
import gears.async.streams.{Scope, StreamApp}
import gears.async.streams.net.udp

def bound(using Io[IpDatagrams], StreamApp.IoSupport, Async^): Unit =
  val packets = Scope(udp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0)).receives)
  packets.take(1).foreachDrop
