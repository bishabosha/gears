package niodemos

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.nio.NioBackend
import gears.async.io.testkit.BufferArena
import gears.async.streams.Resource
import gears.async.streams.StreamApp
import gears.streams.demos.GearsStreamServerSocket

import java.nio.ByteBuffer

given NioBackend.type = NioBackend

object NioStreamDemo extends StreamApp.Simple {

  override def run(using async: Async, io: Io[Interface]): Unit =
    given StreamApp.IoSupport:
      object console extends Console:
        def printLine(msg: String)(using Async): Unit = io.perform(io.ops.blocking(() => Predef.println(msg)))
      def buffers: Resource[Int => ByteBuffer] = Resource:
        val arena = BufferArena.open()
        Resource.onRelease(arena.close())
        arena.allocate
    GearsStreamServerSocket.run(IpSocketAddress(IpAddress.IPv4Loopback, 8080))

}
