package gears.async.streams.net

import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.streams.Resource
import gears.async.streams.StreamApp

/** Servers and clients of TCP: stream sockets at IP addresses. */
object tcp:

  /** A server listening on `address`, with buffers of its own for its connections, made as the platform makes them
    * (`support.buffers`): `connections` of them open at once, each reading and writing up to `bufferSize` bytes at a
    * time.
    */
  def bind(address: IpSocketAddress, connections: Int = 32, bufferSize: Int = 8192)(using
      io: Io[IpStreams],
      support: StreamApp.IoSupport
  ): Resource[StreamServer] =
    StreamServer.listening(connections, bufferSize)(io.ops.listen(address, _))

  /** A client: what an application makes its connections with, however many, which read into and write from buffers
    * that are the client's, made as the platform makes them (`support.buffers`) and freed when it is released.
    * `connections` of them can be open at once, each reading and writing up to `bufferSize` bytes at a time.
    */
  def client(connections: Int = 32, bufferSize: Int = 8192)(using
      io: Io[IpStreams],
      support: StreamApp.IoSupport
  ): Resource[StreamClient[IpSocketAddress]] =
    StreamClient.resource(connections, bufferSize)(io.ops.connect(_, _))

  /** One connection to `address`, of a client of its own: for an application that makes just the one. One that makes
    * several makes a `client`, whose connections share its buffers.
    */
  def connect(address: IpSocketAddress, bufferSize: Int = 8192)(using
      io: Io[IpStreams],
      support: StreamApp.IoSupport
  ): Resource[Connection] = Resource:
    client(connections = 1, bufferSize).acquire().connect(address).acquire()
