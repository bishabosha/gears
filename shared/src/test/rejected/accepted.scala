//> using scala 3.10.1
// The control: the same setting, used as it may be. This one compiles.
import language.experimental.captureChecking
import language.experimental.separationChecking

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
  println(Scope(open().read()))
  // Something made of several, as one of the scope's.
  def server()(using s: Scope^, a: Async^): Server^{s} = Scope.extend(Server(open(), open()))
  println(Scope(server().serve()))
  // A stream of what is read, run within the scope.
  println(Scope { val c = open(); Stream(1, 2).map(i => c.read() + i).runToList })
  // A scope for a parallel stage's work, one for each element.
  println(Stream(1, 2, 3).parEvalMap(2)(i => Scope(open().read() + i)).runToList)
  // The stream of what is read, as a value: each run of it opens a scope for as long as it lasts.
  val reads: Stream[Int] = Stream.scoped { val c = open(); Stream(1, 2).map(i => c.read() + i) }
  println((Stream(0) ++ reads).runToList)
  // Futures that go on until the scope ends.
  println(Scope { val spawn = Scope.spawning(); Future(1)(using spawn, spawn).await })
