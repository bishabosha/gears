package gears.async.tls

import gears.async.Async
import gears.async.io.Interface
import gears.async.io.Io
import gears.async.streams.Buffers
import gears.async.streams.Scope
import gears.async.streams.Scope.{Opening, Resource}
import gears.async.streams.net.Connection

import language.experimental.captureChecking

/** What the connections of one client, or of one server, share: its settings, as the platform's library holds them,
  * until the scope it is opened in ends.
  */
private[tls] abstract class Context(using Opening^) extends Resource:

  /** `under` secured: a client's connection to the server `serverName`, a server's with none. The handshake is done
    * here, and the connection ended with the scope. `pool` is what it has its buffers of, which ends before this is
    * released, and closes the connection as it does.
    */
  def secure[X^ >: {this}](under: Connection^, serverName: String | Null, pool: Buffers^{X})(using
      io: Io[Interface],
      s: (Scope { type C = X })^,
      a: Async^
  ): SecureConnection^{s, under, pool, this}
