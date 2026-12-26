//> using scala 3.10.1
// A handler of plain data, whose plain data is the body itself.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def handler: HttpHandler =
  var kept: Option[ByteSource^] = None
  HttpHandler.of(body => body): request =>
    kept = Some(request.body)
    HttpResponse(200)
