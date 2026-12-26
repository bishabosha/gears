//> using scala 3.10.1
// The stream of what a connection reads is the result of the connection's scope, and run after it.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Chunk, Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer^)(using Async^): Unit =
  val later = Scope(server.accept().reads.map(_.size))
  later.foreachDrop
