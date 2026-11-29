package gears.async.streams.net

import gears.async.io.Io
import gears.async.io.Slot
import gears.async.io.StreamSockets
import gears.async.streams.Buffers
import gears.async.streams.Resource
import gears.async.streams.StreamApp

/** What an application makes its connections with (`tcp.client`, `unix.client`), to addresses of the kind it is a
  * client of: they share its buffers, as a server's connections share the server's.
  */
sealed trait StreamClient[-Address]:

  /** The buffers its connections read into and write from. */
  def buffers: Buffers

  /** How many connections it has buffers for, and so how many can be open at once: one made beyond that waits for
    * another to be released.
    */
  final def connections: Int = buffers.count / 2 // one buffer for each direction

  /** A connection to `address`. It is closed gracefully when it is released: its output is ended, and what the peer
    * still sends is read to its end, so that the peer reads all that was written.
    */
  def connect(address: Address): Resource[Connection]

object StreamClient:

  /** A client whose connections are opened by the op `connect` makes of an address and the slot the socket is put in:
    * what differs between one kind of stream socket and another.
    */
  private[net] def resource[Address](using
      io: Io[StreamSockets],
      support: StreamApp.IoSupport
  )(
      connections: Int,
      bufferSize: Int
  )(open: (Address, Slot[io.ops.Connection]) => io.Op): Resource[StreamClient[Address]] = Resource:
    // A connection holds one buffer for each direction.
    val pool = Buffers(bufferSize, 2 * connections)(support.buffers.acquire())
    new StreamClient[Address]:
      val buffers: Buffers = pool
      def connect(address: Address): Resource[Connection] =
        val socket = Resource.bracket {
          val slot = Slot[io.ops.Connection]
          io.perform(open(address, slot))
          slot.clear()
        }(Connection.closeGracefully(_))
        Connection.resource(buffers, socket)
