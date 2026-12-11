//> using scala 3.10.1
// The stream of what a connection reads is the result of the connection's use, and run after it.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Stream
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  val later = server.accept.use(c => c.reads.map(_.size))
  later.foreachDrop
