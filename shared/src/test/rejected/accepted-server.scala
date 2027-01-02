//> using scala 3.10.1
// The control: a server's connections, used as they may be. This one compiles.
import language.experimental.captureChecking
import language.experimental.separationChecking

import gears.async.*
import gears.async.streams.{Bytes, Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def serve(server: StreamServer^)(using Async^): Unit =
  // Each accepted and used by a future of its own, four at once, and closed when its work is done.
  val sizes: List[Int] =
    Stream(()).repeat.parEvalMap(4)(_ => Scope(server.accept().read().fold(0)(_.size))).take(8).runToList
  println(sizes)
  // Each as a stream of what it reads, run within its scope.
  Stream(()).repeat
    .parEvalSink(4)(_ => Scope { val c = server.accept(); Stream.untilNull(c.readOrNull()).map(_.size).foreachDrop })
    .foreachDrop
  // Each as the stream of what it reads, beside another stream, four run at once by an ordinary parallel stage.
  val sizes2 = server.sessions(c => Stream.untilNull(c.readOrNull()).map(_.size))
  (Stream(0) ++ sizes2.parJoin(4)).take(8).foreachDrop
  // Each taken into something of the caller's making, closed with whatever else was opened for it.
  def framed[X^ >: {server}]()(using s: Scope.Of[X]^, a: Async^): Framed^{s, server} =
    Scope.extend[{server}](Framed(server.accept[{X, s}]()))
  Stream(()).repeat.parEvalSink(4)(_ => Scope(println(framed().size()))).foreachDrop
  // Two accepted in one scope, which closes both.
  Scope { val (a, b) = (server.accept(), server.accept()); println(a.read().size + b.read().size) }

class Framed(val under: Connection^):
  def size()(using Async^): Int = under.read().fold(0)(_.size)
