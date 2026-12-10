//> using scala 3.10.1
// The streams of what the connections read are run by an ordinary parallel stage, which they are not lent to.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Stream
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  server.accepts.map(c => Stream.untilNull(c.readOrNull())).parJoin(4).foreachDrop
