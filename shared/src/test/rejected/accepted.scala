//> using scala 3.10.1
// The control: the same setting, used as it may be. This one compiles.
import language.experimental.captureChecking

import gears.async.*
import gears.async.default.given
import gears.async.streams.{Resource, Stream}

class Connection:
  def read(): Int = 1
  def close(): Unit = ()
class Server(val first: Connection^, val second: Connection^):
  def serve(): Int = first.read() + second.read()

def test(using Async^): Unit =
  val conn = Resource.bracket(Connection())(_.close())
  val server: Resource[Server] = Resource(Server(conn.acquire(), conn.acquire()))
  println(conn.use(c => c.read()))
  println(server.use(s => s.serve()))
  // A stream of what a resource reads, run within its use.
  println(conn.use(c => Stream(1, 2).map(i => c.read() + i).runToList))
  // And a resource used by a parallel stage's work, one for each element.
  println(Stream(1, 2, 3).parEvalMap(2)(i => conn.use(c => c.read() + i)).runToList)
  // The stream of what a resource reads, as a value: each run of it acquires the resource for as long as it lasts.
  val reads: Stream[Int] = conn.stream(c => Stream(1, 2).map(i => c.read() + i))
  println((Stream(0) ++ reads).runToList)
