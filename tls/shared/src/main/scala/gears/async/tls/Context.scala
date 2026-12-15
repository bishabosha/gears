package gears.async.tls

import gears.async.Async
import gears.async.streams.Scope
import gears.async.streams.net.Connection

import language.experimental.captureChecking

/** What the connections of one client, or of one server, share: its settings, as the platform's library holds them. */
private[tls] trait Context:

  /** `under` secured: a client's connection to the server `serverName`, a server's with none. The handshake is done
    * here, and the connection ended with the scope.
    */
  def secure(under: Connection^, serverName: String | Null)(using
      s: Scope^,
      a: Async^
  ): SecureConnection^{s, under, this}

  def free(): Unit
