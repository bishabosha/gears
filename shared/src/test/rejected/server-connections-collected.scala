//> using scala 3.10.1
// A server's connections are taken out of their uses and collected into a list.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Stream
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  val all: List[Connection] = server.accepts.map(_.use(c => c)).take(8).runToList
  println(all.head.read())
