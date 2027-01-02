//> using scala 3.10.1
// A web socket is released before its scope ends.
import language.experimental.captureChecking

import gears.async.*
import gears.async.http.{HttpClient, WebSocket}
import gears.async.streams.Scope

def test(client: HttpClient^)(using s: Scope^, a: Async^): Unit =
  val socket = WebSocket.connect(client, "ws://localhost/echo")
  socket.release()
