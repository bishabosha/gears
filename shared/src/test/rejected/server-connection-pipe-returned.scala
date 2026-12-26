//> using scala 3.10.1
// A connection's `writes`, the stage that writes to it, is the result of the connection's scope.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Chunk, Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer^)(using Async^): Unit =
  val writing = Scope {
    val writes = server.accept().writes
    writes
  }
  Stream(Chunk.empty[Byte]).through(writing).foreachDrop
