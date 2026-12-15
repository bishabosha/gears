//> using scala 3.10.1
// NOT CAUGHT: a future of an outer group reads a connection after its scope has ended. A future is not capture
// checked.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Chunk, Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer^)(using Async^): Unit =
  Async.group: spawn ?=>
    Stream(()).repeat
      .evalSink(_ => Scope { val c = server.accept(); Future({ c.read(); () })(using spawn, spawn); () })
      .foreachDrop
