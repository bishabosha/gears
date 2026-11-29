package gears.async.streams.net

import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.Slot
import gears.async.streams.Buffers
import gears.async.streams.Resource
import gears.async.streams.StreamApp

object tcp:

  /** A server listening on `address`, with buffers of its own for its connections, made as the platform makes them
    * (`support.buffers`): `connections` of them open at once, each reading and writing up to `bufferSize` bytes at a
    * time.
    */
  def bind(address: IpSocketAddress, connections: Int = 32, bufferSize: Int = 8192)(using
      io: Io[IpStreams],
      support: StreamApp.IoSupport
  ): Resource[StreamServer] =
    val buffers = Resource:
      Buffers(bufferSize, 2 * connections)(support.buffers.acquire()) // a connection holds one for each direction
    val listening = Resource.bracket {
      val slot = Slot[io.ops.Listener]
      io.perform(io.ops.listen(address, slot))
      val listener = slot.clear()
      support.console.printLine(s"Socket $listener is now listening for connections.")
      listener
    }(listener => io.perform(io.ops.close(listener)))
    StreamServer.resource(buffers, listening)
