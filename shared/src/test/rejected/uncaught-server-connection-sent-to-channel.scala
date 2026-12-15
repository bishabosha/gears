//> using scala 3.10.1
// NOT CAUGHT: a connection is sent to a channel. The channel is not capture checked, and what is given to code that is
// not is taken on trust.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Chunk, Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer^)(using Async^): Unit =
  val handed = BufferedChannel[Connection](8)
  Stream(()).repeat.evalSink(_ => Scope(handed.send(server.accept()))).foreachDrop
