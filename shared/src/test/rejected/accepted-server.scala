//> using scala 3.10.1
// The control: a server's connections, used as they may be. This one compiles.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Owned, Resource, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer)(using Async^): Unit =
  // Each used by a future of its own, four at once, and closed when its work is done.
  val sizes: List[Int] = server.accepts.parEvalMap(4)(_.use(c => c.read().fold(0)(_.size))).take(8).runToList
  println(sizes)
  // Each as a stream of what it reads, run within its use.
  server.accepts.parEvalSink(4)(_.use(c => Stream.untilNull(c.readOrNull()).map(_.size).foreachDrop)).foreachDrop
  // Each as the stream of what it reads, beside another stream, four run at once by an ordinary parallel stage.
  val sizes2 = server.accepts.map(_.stream(c => Stream.untilNull(c.readOrNull()).map(_.size)))
  (Stream(0) ++ sizes2.parJoin(4)).take(8).foreachDrop
  // Each taken into a resource of the caller's making, which closes it with whatever else it acquired.
  server.accepts.parEvalSink(4)(accepted => Resource(accepted.acquire()).use(c => println(c.read()))).foreachDrop
  // Something made over each, owned as the connection was, and used once with it.
  val framed = server.accepts.map(accepted => Owned(Framed(accepted.acquire())))
  framed.parEvalSink(4)(_.use(f => println(f.size()))).foreachDrop

class Framed(val under: Connection^):
  def size()(using Async^): Int = under.read().fold(0)(_.size)
