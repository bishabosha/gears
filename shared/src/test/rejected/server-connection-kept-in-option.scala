//> using scala 3.10.1
// A server's connection, wrapped in an `Option`, is kept in a variable outside its scope.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Bytes, Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer^)(using Async^): Unit =
  var kept: Option[Connection] = None
  Stream(()).repeat.sink(_ => Scope { kept = Some(server.accept()) }).foreachDrop
  println(kept.map(_.read()))
