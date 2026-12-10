//> using scala 3.10.1
// A parallel stage gives a closure over the connection as its result.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Stream
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  val readers = server.accepts.parEvalMap(4)(c => () => c.readOrNull()).take(8).runToList
  println(readers.head())
