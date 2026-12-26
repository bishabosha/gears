//> using scala 3.10.1
// The body of a response is kept in a variable outside the scope it was asked for in.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def ask(client: HttpClient^)(using Async^): Unit =
  var kept: Option[ByteSource] = None
  Scope { kept = Some(client.send(HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty)).body) }
  println(kept.map(_.read()))
