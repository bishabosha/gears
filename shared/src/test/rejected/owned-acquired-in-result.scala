//> using scala 3.10.1
// A server's connection, acquired in a block, is the result of the use of what the block made.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Resource, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  val all: List[Connection] = server.accepts.evalMap(accepted => Resource(accepted.acquire()).use(c => c)).runToList
  println(all.map(_.read()))
