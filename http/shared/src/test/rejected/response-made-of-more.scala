//> using scala 3.10.1
// A handler answers with a stream of the application's, and says its responses are made of nothing.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def handler(ticks: Stream[Chunk[Byte]]^): HttpHandler =
  HttpHandler((request, body) => HttpResponse(200, Nil, HttpBody.Streamed(ticks)))
