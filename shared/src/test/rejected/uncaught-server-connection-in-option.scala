//> using scala 3.10.1
// NOT CAUGHT: a connection wrapped in an `Option` is kept in a variable outside its stage. Scala 3.10.1 compiles this; the
// nightly of 2026-12-10 (3.11.0-RC1) rejects it, as it should be.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Stream
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  var kept: Option[Connection] = None
  server.accepts.evalSink(c => kept = Some(c)).foreachDrop
  println(kept.map(_.read()))
