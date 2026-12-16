//> using scala 3.10.1
// A client is kept beyond the scope it was made in, which closes the connections it keeps.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def ask(using Io[IpStreams & Resolving], StreamApp.IoSupport, Async^): Unit =
  val client = Scope(HttpClient())
  Scope(println(client.send(HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty)).status))
