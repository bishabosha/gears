package gears.async.tls

import gears.async.Async
import gears.async.io.Interface
import gears.async.io.Io
import gears.async.streams.Buffers
import gears.async.streams.Scope
import gears.async.streams.Scope.Opening
import gears.async.streams.net.Connection

import language.experimental.captureChecking

/** A context whose connections are each a TLS socket's of Node's, which keeps its own buffers. */
private[tls] abstract class NodeContext(using Opening^) extends Context:

  /** `under` secured: a client's to the server `serverName`, a server's with none. */
  def opened(under: Connection^, serverName: String | Null, set: Buffers.Set^)(using
      io: Io[Interface],
      s: Scope^,
      a: Async^
  ): SecureConnection^{s, under, this}

  final def secure[X^ >: {this}](under: Connection^, serverName: String | Null, pool: Buffers^{X})(using
      io: Io[Interface],
      s: (Scope { type C = X })^,
      a: Async^
  ): SecureConnection^{s, under, pool, this} = Scope.extend[{under, pool, this}]:
    val set = pool.hold() // of no buffers: for how many there may be at once
    opened(under, serverName, set)
