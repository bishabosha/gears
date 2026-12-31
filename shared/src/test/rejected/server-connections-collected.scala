//> using scala 3.10.1
// A server's connections are taken out of their scopes and collected into a list.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Bytes, Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer^)(using Async^): Unit =
  val all: List[Connection] = Stream(()).repeat.map(_ => Scope(server.accept())).take(8).runToList
  println(all.head.read())
