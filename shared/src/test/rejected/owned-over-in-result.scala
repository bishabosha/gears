//> using scala 3.10.1
// What a block makes over a server's connection is the result of its use, and the results are collected.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Owned, Resource, Stream}
import gears.async.streams.net.{Connection, StreamServer}

class Framed(val under: Connection^):
  def size()(using Async^): Int = under.read().fold(0)(_.size)

def serve(server: StreamServer)(using Async^): Unit =
  val framed = server.accepts.map(accepted => Owned(Framed(accepted.acquire())))
  val all: List[Framed^] = framed.evalMap(_.use(f => f)).runToList
  println(all.size)
