package gears.async.streams.net

import gears.async.Async
import gears.async.io.Io
import gears.async.io.UnixAddress
import gears.async.io.UnixDatagrams
import gears.async.io.UnixStreams
import gears.async.streams.Buffers
import gears.async.streams.Scope
import gears.async.streams.StreamApp

import language.experimental.captureChecking
import language.experimental.separationChecking

/** Servers and clients of Unix domain stream sockets: stream sockets at paths. They are `tcp`'s in every way but the
  * address: the same servers, clients and connections. And Unix domain datagram sockets, which are `udp`'s likewise.
  */
object unix:

  /** A server listening on the socket file at `address`, as `tcp.bind` does on an IP address. The file is made by
    * listening, in place of a socket file already there, and removed when the scope ends.
    */
  def bind(address: UnixAddress, connections: Int = 32, bufferSize: Int = 65536)(using
      io: Io[UnixStreams],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): StreamServer^{s} =
    StreamServer.listening(connections, bufferSize)(io.ops.listen(address, _))

  /** A client of servers at socket files, as `tcp.client` is of servers at IP addresses. */
  def client(connections: Int = 32, bufferSize: Int = 65536)(using
      io: Io[UnixStreams],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): StreamClient[UnixAddress]^{s} =
    StreamClient.open(connections, bufferSize)(io.ops.connect(_, _))

  /** One connection to the server at `address`, of a client of its own, as `tcp.connect` is. */
  def connect(address: UnixAddress, bufferSize: Int = 65536)(using
      io: Io[UnixStreams],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): Connection^{s} = Scope.extend:
    client(connections = 1, bufferSize).connect(address)

  /** A datagram socket bound to the socket file at `address`, as `udp.bind` is to an IP address. */
  def bindDatagram(address: UnixAddress, maxPacketSize: Int = DatagramSocket.MaxPacketSize, senders: Int = 1)(using
      io: Io[UnixDatagrams],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): DatagramSocket[UnixAddress]^{s} =
    val own = DatagramSocket.pool(sockets = 1, maxPacketSize, senders)
    DatagramSocket
      .bound[UnixAddress, io.ops.UnixBoundDatagram](own)(
        io.ops.bindDatagram(address, _),
        io.ops.close(_),
        io.ops.localAddress(_),
        io.ops.receive(_, _, _),
        io.ops.send(_, _, _)
      )

  /** A datagram socket connected to the one at `remote`, as `udp.connect` is. A client that wants replies binds a
    * `local` path of its own: a socket with none has no address for a reply to go to.
    */
  def connectDatagram(
      remote: UnixAddress,
      local: UnixAddress | Null = null,
      maxPacketSize: Int = DatagramSocket.MaxPacketSize
  )(using
      io: Io[UnixDatagrams],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): ConnectedDatagramSocket[UnixAddress]^{s} =
    datagramClient(sockets = 1, maxPacketSize).connect(remote, local)

  /** A client: what an application makes its connected sockets with, however many, which share buffers that are the
    * client's, freed when the scope ends. `sockets` of them can be open at once, each for packets of up to
    * `maxPacketSize` bytes: one made beyond that waits for another to be released.
    */
  def datagramClient(sockets: Int = 32, maxPacketSize: Int = DatagramSocket.MaxPacketSize)(using
      io: Io[UnixDatagrams],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): DatagramClient[UnixAddress]^{s} =
    DatagramSocket.client[UnixAddress](sockets, maxPacketSize)(
      new DatagramSocket.Connecting[UnixAddress]:
        def apply(buffers: Buffers^, remote: UnixAddress, local: UnixAddress | Null)(using
            s: Scope^,
            a: Async^
        ): ConnectedDatagramSocket[UnixAddress]^{s, buffers} =
          DatagramSocket.connected[UnixAddress, io.ops.UnixConnectedDatagram](buffers)(
            io.ops.connectDatagram(local, remote, _),
            io.ops.close(_),
            io.ops.localAddress(_),
            io.ops.peerAddress(_),
            io.ops.receive(_, _),
            io.ops.send(_, _)
          )
    )
