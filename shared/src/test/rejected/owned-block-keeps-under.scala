//> using scala 3.10.1
// A block that makes something over a server's connection keeps the connection in a variable outside.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Owned, Resource, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  var kept: Connection | Null = null
  val counted = server.accepts.map { accepted =>
    Owned:
      kept = accepted.acquire()
      1
  }
  counted.evalSink(_.use(n => println(n))).foreachDrop
  println(kept.nn.read())
