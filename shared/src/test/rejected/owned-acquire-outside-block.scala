//> using scala 3.10.1
// A server's connection is acquired where no block is there to release it: there is no owner to acquire it for.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Stream
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  server.accepts.evalSink(accepted => println(accepted.acquire().read())).foreachDrop
