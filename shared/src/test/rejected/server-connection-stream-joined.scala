//> using scala 3.10.1
// The streams of what the connections read leave their scopes, to be run by a parallel stage.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Chunk, Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer^)(using Async^): Unit =
  Stream(()).repeat
    .evalMap(_ => Scope { val c = server.accept(); Stream.untilNull(c.readOrNull()) })
    .parJoin(4)
    .foreachDrop
