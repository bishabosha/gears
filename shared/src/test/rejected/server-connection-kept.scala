//> using scala 3.10.1
// A server's connection is kept in a variable outside its use.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Stream
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  var kept: Connection^ = null.asInstanceOf[Connection]
  server.accepts.evalSink(_.use(c => kept = c)).foreachDrop
