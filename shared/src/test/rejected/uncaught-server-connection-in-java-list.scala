//> using scala 3.10.1
// NOT CAUGHT: a connection is added to a Java collection, which is not capture checked.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Chunk, Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer^)(using Async^): Unit =
  val all = java.util.ArrayList[Connection]()
  Stream(()).repeat.evalSink(_ => Scope { all.add(server.accept()); () }).foreachDrop
