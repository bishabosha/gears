package gears.async.tls

import gears.async.streams.Resource
import gears.async.streams.net.Connection

/** What the connections of one client, or of one server, share: its settings, as the platform's library holds them. */
private[tls] trait Context:

  /** `under` secured: a client's connection to the server `serverName`, a server's with none. The handshake is done as
    * the resource is acquired.
    */
  def secure(under: Connection, serverName: String | Null): Resource[SecureConnection]

  def free(): Unit
