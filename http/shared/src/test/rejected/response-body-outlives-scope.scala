//> using scala 3.10.1
// The body of a response is read after the scope it was asked for in, when its connection is another request's.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def ask(client: HttpClient^)(using Async^): Unit =
  val response = Scope(client.send(HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty)))
  println(Http1.all(response.body).length)
