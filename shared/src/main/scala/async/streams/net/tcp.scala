package gears.async.streams.net

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.Protocol
import gears.async.io.Resolving
import gears.async.io.Slot
import gears.async.io.SocketOptions
import gears.async.streams.Scope
import gears.async.streams.StreamApp

import language.experimental.captureChecking
import language.experimental.separationChecking

/** Servers and clients of TCP: stream sockets at IP addresses. */
object tcp:

  /** A server listening on `address`, with buffers of its own for its connections, made as the platform makes them
    * (`support.buffers`): `connections` of them open at once, each reading and writing up to `bufferSize` bytes at a
    * time. The listener opens with `options`, and gives each connection it accepts those that are a connection's
    * (`NoDelay`, `KeepAlive`): one the backend has not, or that is not a listener's, fails here.
    */
  def bind(
      address: IpSocketAddress,
      connections: Int = 32,
      bufferSize: Int = 65536,
      options: SocketOptions = SocketOptions.default
  )(using
      io: Io[IpStreams],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): StreamServer^{s} =
    StreamServer.listening(connections, bufferSize)(io.ops.listen(address, options, _))

  /** A client: what an application makes its connections with, however many, which read into and write from buffers
    * that are the client's, made as the platform makes them (`support.buffers`) and freed when the scope ends.
    * `connections` of them can be open at once, each reading and writing up to `bufferSize` bytes at a time. Each opens
    * with `options`: one the backend has not, or that is not a connection's, fails the connecting.
    */
  def client(connections: Int = 32, bufferSize: Int = 65536, options: SocketOptions = SocketOptions.default)(using
      io: Io[IpStreams],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): StreamClient[IpSocketAddress]^{s} =
    StreamClient.open(connections, bufferSize)(io.ops.connect(_, options, _))

  /** One connection to `address`, of a client of its own: for an application that makes just the one. One that makes
    * several makes a `client`, whose connections share its buffers.
    */
  def connect(address: IpSocketAddress, bufferSize: Int = 65536, options: SocketOptions = SocketOptions.default)(using
      io: Io[IpStreams],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): Connection^{s} = Scope.extend:
    client(connections = 1, bufferSize, options).open(address)

  /** One connection to `port` at `host`, a name or an address, of a client of its own: at whichever of the host's
    * addresses answers first (`StreamClient.connectFirst`). One that makes several, or sets the attempts' delay, makes
    * a `client` and connects with that.
    */
  def connect(host: String, port: Int)(using
      io: Io[IpStreams & Resolving],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): Connection^{s} = Scope.extend:
    client(connections = 1)
      .openFirst(resolve(host, port), StreamClient.AttemptDelay, StreamClient.ConnectTimeout)

  /** One connection to `port` at `host`, as `connect(host, port)` makes it, that opens with `options`. */
  def connect(host: String, port: Int, options: SocketOptions)(using
      io: Io[IpStreams & Resolving],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): Connection^{s} = connect(host, port, options, StreamClient.ConnectTimeout)

  /** One connection to `port` at `host`, as `connect(host, port)` makes it, that opens with `options`, and has
    * `timeout` to connect in, all its attempts together.
    */
  def connect(
      host: String,
      port: Int,
      options: SocketOptions,
      timeout: scala.concurrent.duration.FiniteDuration
  )(using
      io: Io[IpStreams & Resolving],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): Connection^{s} = Scope.extend:
    client(connections = 1, options = options)
      .openFirst(resolve(host, port), StreamClient.AttemptDelay, timeout)

  /** The addresses of `host`, a name or an address, at `port`, in the order they are to be tried (`candidates`). Fails
    * with an `IOException` if the name cannot be resolved.
    */
  def resolve(host: String, port: Int)(using io: Io[Resolving], async: Async^): List[IpSocketAddress] =
    resolve(host).map(IpSocketAddress(_, port))

  /** The addresses of `host`, a name or an address, in the order they are to be tried (`candidates`). Fails with an
    * `IOException` if the name cannot be resolved.
    */
  def resolve(host: String)(using io: Io[Resolving], async: Async^): List[IpAddress] =
    val into = Slot[List[IpAddress]]()
    io.perform(io.ops.resolve(host, into))
    candidates(into.clear())

  /** The addresses in the order they are tried (RFC 8305 §4): the families alternate, IPv6 first, each in the order it
    * was resolved in.
    */
  def candidates(addresses: List[IpAddress]): List[IpAddress] =
    val (v6, v4) = addresses.distinct.partition(_.protocol == Protocol.IPv6)
    val paired = v6.zip(v4).flatMap((six, four) => List(six, four))
    paired ++ v6.drop(v4.length) ++ v4.drop(v6.length)
