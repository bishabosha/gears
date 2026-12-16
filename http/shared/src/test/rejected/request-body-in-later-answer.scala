//> using scala 3.10.1
// A handler answers a request with the body of an earlier one.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def handler: HttpHandler =
  var last: Option[HttpBody^] = None
  HttpHandler: (request: HttpRequest[Unit], body: ByteSource^) =>
    val before = last
    last = Some(HttpBody.Source(body))
    HttpResponse(200, Nil, before.getOrElse(HttpBody.Empty))
