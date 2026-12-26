//> using scala 3.10.1
// A scope gives a closure over the connection as its result.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Chunk, Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer^)(using Async^): Unit =
  val readers =
    Stream(()).repeat.parEvalMap(4)(_ => Scope { val c = server.accept(); () => c.readOrNull() }).take(8).runToList
  println(readers.head())
