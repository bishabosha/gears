//> using scala 3.10.1
// A server's connection, acquired in a block, is kept in a variable outside it.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Resource, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  var kept: Connection | Null = null
  server.accepts.evalSink { accepted =>
    val taking = Resource:
      val c = accepted.acquire()
      kept = c
      c
    taking.use(c => println(c.read()))
  }.foreachDrop
  println(kept.nn.read())
