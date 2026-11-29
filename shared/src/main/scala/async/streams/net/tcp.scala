package gears.async.streams.net

import gears.async.io.IpSocketAddress
import gears.async.io.IpAddress
import gears.async.io.IpStreams
import gears.async.io.Io
import gears.async.io.Slot

import gears.async.streams.Stream
import gears.async.streams.Resource
import gears.async.streams.StreamApp
import gears.async.Async

object tcp:

  /** A server listening on `address`, with a pool of buffers for its connections' reads: both its own, closed with
    * it.
    */
  def bind(address: IpSocketAddress)(using io: Io[IpStreams], support: StreamApp.IoSupport): Resource[StreamServer] =
    val pool = Resource.bracket(io.backend.pool(8192, 64))(_.close())
    val listening = Resource.bracket {
      val slot = Slot[io.ops.Listener]
      io.perform(io.ops.listen(address, slot))
      val listener = slot.clear()
      support.console.println(s"Socket $listener is now listening for connections.")
      listener
    }(listener => io.perform(io.ops.close(listener)))
    StreamServer.resource(pool, listening)
