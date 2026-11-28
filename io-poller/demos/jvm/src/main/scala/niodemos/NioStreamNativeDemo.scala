package niodemos

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.streams.StreamApp
import gears.streams.demos.GearsStreamServerSocket

/** `NioStreamDemo` with each connection handled by stream combinators (`GearsStreamServerSocket`). */
object NioStreamNativeDemo extends StreamApp.Simple {

  override def run(using async: Async, io: Io[Interface]): Unit =
    given StreamApp.IoSupport:
      object console extends Console:
        def println(msg: String)(using Async): Unit = io.perform(io.ops.blocking(() => Predef.println(msg)))
    GearsStreamServerSocket.run(IpSocketAddress(IpAddress.IPv4Loopback, 8080))
}
