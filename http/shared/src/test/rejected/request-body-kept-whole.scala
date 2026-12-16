//> using scala 3.10.1
// A handler keeps the body of its request beyond the request, written out with the request whole, which is the body's scope.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def handler: HttpHandler =
  var kept: Option[ByteSource^] = None
  new HttpHandlerOf[{}]:
    def apply(using s: Scope^, a: Async^)(request: HttpRequest[ByteSource^{s}]): HttpResponse[HttpBody^{s}] =
      kept = Some(request.body)
      HttpResponse(200)
