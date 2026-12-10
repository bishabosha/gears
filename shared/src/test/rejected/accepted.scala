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
  println(Stream.resource(conn).parEvalMap(2)(c => c.read()).runToList)
  println(Stream.resource(conn).flatMap(c => Stream(1, 2).map(i => c.read() + i)).runToList)
  println(Stream.resource(conn).parFlatMap(2)(c => Stream(1, 2).map(i => c.read() + i)).runToList)
