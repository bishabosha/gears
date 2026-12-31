//> using scala 3.10.1
// What spawns futures in a scope is returned from it: nothing would cancel what is spawned with it.
import language.experimental.captureChecking

import gears.async.*
import gears.async.default.given
import gears.async.streams.{Scope, Stream}

class Connection:
  def read(): Int = 1
  def close(): Unit = ()
class Server(val first: Connection^, val second: Connection^):
  def serve(): Int = first.read() + second.read()

def open()(using s: Scope^, a: Async^): Connection^{s} = Scope.bracket(Connection())(_.close())

def test(using Async^): Unit =
  val spawn = Scope { (_, spawn) ?=> spawn }
  println(Future(1)(using spawn, spawn).await)
