package gears.async.streams.net

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpDatagrams
import gears.async.io.IpSocketAddress
import gears.async.streams.Buffers
import gears.async.streams.Scope
import gears.async.streams.StreamApp

import language.experimental.captureChecking
import language.experimental.separationChecking

/** Sockets of UDP: datagram sockets at IP addresses. */
object udp:

  /** A socket bound to `address`, port 0 for any, which receives from and sends to anyone: what a server is. Its
    * buffers are its own, made as the platform makes them (`support.buffers`), for packets of up to `maxPacketSize`
    * bytes: one to receive into, and `senders` to send from, so that many futures can have a packet ready to go at
    * once; one that sends beyond that waits for a buffer. It is closed when the scope ends.
    */
  def bind(address: IpSocketAddress, maxPacketSize: Int = DatagramSocket.MaxPacketSize, senders: Int = 1)(using
      io: Io[IpDatagrams],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): DatagramSocket[IpSocketAddress]^{s} =
    Scope.extend:
      val own = DatagramSocket.pool(sockets = 1, maxPacketSize, senders)
      DatagramSocket
        .bound[IpSocketAddress, io.ops.BoundDatagram](own)(
          io.ops.bindDatagram(address, _),
          io.ops.close(_),
          io.ops.localAddress(_),
          io.ops.receive(_, _, _),
          io.ops.send(_, _, _)
        )

  /** A socket connected to `remote`, which sends to it and hears only it: what a client is. It is bound to `local` if
    * given, else to a port of the system's choosing. Connecting sends nothing, and so says nothing of whether anyone is
    * there. It is of a client of its own: an application that makes several makes a `client`, whose sockets share its
    * buffers.
    */
  def connect(
      remote: IpSocketAddress,
      local: IpSocketAddress | Null = null,
      maxPacketSize: Int = DatagramSocket.MaxPacketSize
  )(using
      io: Io[IpDatagrams],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): ConnectedDatagramSocket[IpSocketAddress]^{s} =
    Scope.extend:
      client(sockets = 1, maxPacketSize).connect(remote, local)

  /** A client: what an application makes its connected sockets with, however many, which share buffers that are the
    * client's, freed when the scope ends. `sockets` of them can be open at once, each for packets of up to
    * `maxPacketSize` bytes: one made beyond that waits for another to be released.
    */
  def client(sockets: Int = 32, maxPacketSize: Int = DatagramSocket.MaxPacketSize)(using
      io: Io[IpDatagrams],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): DatagramClient[IpSocketAddress]^{s} =
    DatagramSocket.client[IpSocketAddress](sockets, maxPacketSize)(
      new DatagramSocket.Connecting[IpSocketAddress]:
        def apply(buffers: Buffers^, remote: IpSocketAddress, local: IpSocketAddress | Null)(using
            s: Scope^,
            a: Async^
        ): ConnectedDatagramSocket[IpSocketAddress]^{s, buffers} =
          DatagramSocket.connected[IpSocketAddress, io.ops.ConnectedDatagram](buffers)(
            io.ops.connectDatagram(local, remote, _),
            io.ops.close(_),
            io.ops.localAddress(_),
            io.ops.peerAddress(_),
            io.ops.receive(_, _),
            io.ops.send(_, _)
          )
    )
