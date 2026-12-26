//> using scala 3.10.1
// A handler keeps something opened in the scope of its request beyond the request.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def handler: HttpHandler =
  var kept: Option[ByteSource^] = None
  HttpHandler: (incoming: Incoming^) =>
    kept = Some(Scope.bracket(using incoming.scope)(incoming.body)(_ => ()))
    HttpResponse(200)
