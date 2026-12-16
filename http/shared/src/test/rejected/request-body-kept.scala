//> using scala 3.10.1
// A handler keeps the body of its request beyond the request, which is the body's scope.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def handler: HttpHandler =
  var kept: Option[ByteSource^] = None
  HttpHandler: (request: HttpRequest[Unit], body: ByteSource^) =>
    kept = Some(body)
    HttpResponse(200)
