//> using scala 3.10.1
// A handler keeps what it made of a body that it did not read: the body itself.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def handler: HttpHandler =
  var kept: Option[HttpRequest[ByteSource^]] = None
  HttpHandler: (incoming: Incoming^) =>
    kept = Some(incoming.read(body => body))
    HttpResponse(200)
