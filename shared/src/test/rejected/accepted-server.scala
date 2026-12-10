//> using scala 3.10.1
// The control: a server's connections, used as they may be. This one compiles.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Stream
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  // Each read on its own future, four at once, and closed when its work is done.
  val sizes: List[Int] = server.accepts.parEvalMap(4)(c => c.read().fold(0)(_.size)).take(8).runToList
  println(sizes)
  // Each as a stream of what it reads, four run at once, and closed when its stream has ended.
  server.accepts.parFlatMap(4)(c => Stream.untilNull(c.readOrNull()).map(_.size)).take(8).foreachDrop
  server.accepts.parEvalSink(4)(c => c.endOfOutput()).take(0).foreachDrop
