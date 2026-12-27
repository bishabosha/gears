//> using scala 3.10.1
// A server's connection is kept in a variable outside its scope.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Bytes, Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer^)(using Async^): Unit =
  var kept: Connection^ = null.asInstanceOf[Connection]
  Stream(()).repeat.sink(_ => Scope { kept = server.accept() }).foreachDrop
