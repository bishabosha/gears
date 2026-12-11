//> using scala 3.10.1
// The stream made of a server's connection emits the connection itself.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Stream
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  val all = server.accepts.map(_.stream(c => Stream(c))).parJoin(4).take(8).runToList
  println(all.head.read())
