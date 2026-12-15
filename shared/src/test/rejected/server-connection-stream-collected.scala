//> using scala 3.10.1
// The stream of what a connection reads is the result of its scope, to be run once the connection is closed.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Chunk, Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer^)(using Async^): Unit =
  val later = Stream(()).repeat
    .evalMap(_ => Scope { val c = server.accept(); Stream.untilNull(c.readOrNull()) })
    .take(8)
    .runToList
  println(later.head.runToList)
