//> using scala 3.10.1
// A handler keeps the web socket it agreed to, beyond the function that serves it.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def handler: HttpHandler =
  var kept: Option[WebSocket] = None
  HttpHandler((incoming: Incoming^) => WebSocket.accept(incoming.head)(socket => kept = Some(socket)))
