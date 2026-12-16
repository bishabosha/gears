//> using scala 3.10.1
// A web socket is used after the scope it was opened in, which closed it and its connection.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def ask(client: HttpClient^)(using Async^): Unit =
  val socket = Scope(WebSocket.connect(client, "ws://localhost/echo"))
  socket.sendText("hello")
