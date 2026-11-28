package niodemos

import gears.async.io.nio.NioBackend


import gears.streams.demos.GearsServerSocket
import gears.async.streams.StreamApp
import gears.async.streams.StreamApp.System
import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.IpAddress
import gears.async.io.Blocking

given NioBackend.type = NioBackend

object NioStreamDemo extends StreamApp.Simple {

  override def run(using async: Async, io: Io[Interface]): Unit =
    given StreamApp.IoSupport:
      object console extends Console:
        def println(msg: String)(using Async): Unit = io.perform(io.ops.blocking(() => Predef.println(msg)))
    GearsServerSocket.run(IpSocketAddress(IpAddress.IPv4Loopback, 8080))




}
