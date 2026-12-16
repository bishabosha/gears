//> using scala 3.10.1
// A stream of the events of a response is run after the scope the response was asked for in.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def ask(client: HttpClient^)(using Async^): Unit =
  val events = Scope(ServerSentEvents.events(client.send(HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty))))
  println(events.take(1).runToList)
