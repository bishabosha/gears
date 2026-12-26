//> using scala 3.10.1
// A handler of plain data, whose plain data is the body itself, answers with it.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def handler: HttpHandler =
  HttpHandler.of[{}, ByteSource^]((body: ByteSource^) => body)(request => HttpResponse(200, Nil, HttpBody.Source(request.body)))
