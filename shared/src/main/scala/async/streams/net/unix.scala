package gears.async.streams.net

import gears.async.io.Io
import gears.async.io.UnixAddress
import gears.async.io.UnixStreams
import gears.async.streams.Resource
import gears.async.streams.StreamApp

/** Servers and clients of Unix domain stream sockets: stream sockets at paths. They are `tcp`'s in every way but the
  * address: the same servers, clients and connections.
  */
object unix:

  /** A server listening on the socket file at `address`, as `tcp.bind` does on an IP address. The file is made by
    * listening, in place of a socket file already there, and removed when the server is released.
    */
  def bind(address: UnixAddress, connections: Int = 32, bufferSize: Int = 8192)(using
      io: Io[UnixStreams],
      support: StreamApp.IoSupport
  ): Resource[StreamServer] =
    StreamServer.listening(connections, bufferSize)(io.ops.listen(address, _))

  /** A client of servers at socket files, as `tcp.client` is of servers at IP addresses. */
  def client(connections: Int = 32, bufferSize: Int = 8192)(using
      io: Io[UnixStreams],
      support: StreamApp.IoSupport
  ): Resource[StreamClient[UnixAddress]] =
    StreamClient.resource(connections, bufferSize)(io.ops.connect(_, _))

  /** One connection to the server at `address`, of a client of its own, as `tcp.connect` is. */
  def connect(address: UnixAddress, bufferSize: Int = 8192)(using
      io: Io[UnixStreams],
      support: StreamApp.IoSupport
  ): Resource[Connection] = Resource:
    client(connections = 1, bufferSize).acquire().connect(address).acquire()
