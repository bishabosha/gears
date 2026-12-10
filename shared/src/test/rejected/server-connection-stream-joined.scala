//> using scala 3.10.1
// The streams of what the connections read leave their uses, to be run by a parallel stage.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Stream
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  server.accepts.map(_.use(c => Stream.untilNull(c.readOrNull()))).parJoin(4).foreachDrop
