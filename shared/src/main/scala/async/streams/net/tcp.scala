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

  def bind(address: IpSocketAddress)(using io: Io[IpStreams], support: StreamApp.IoSupport)(using Async): Resource[StreamServer] =
    val slot = Slot[io.ops.Listener]
    val make = io.ops.listen(address, slot)
    StreamServer.resource(io.backend.pool(8192, 64)):
      Resource.acquire({
        io.perform(make) // TODO: io error handling
        val listener = slot.clear()
        support.console.println(s"Socket $listener is now listening for connections.")
        listener
      })(listener => io.perform(io.ops.close(listener)))
