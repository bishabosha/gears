//> using scala 3.10.1
// A connection's `writes`, the stage that writes to it, is the result of the connection's use.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Chunk, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  val writing = server.accept.use { c =>
    val writes = c.writes
    writes
  }
  Stream(Chunk.empty[Byte]).through(writing).foreachDrop
