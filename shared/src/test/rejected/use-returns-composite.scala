//> using scala 3.10.1
// A resource made of others is returned from its use.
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
  val server = Resource[Server](Server(conn.acquire(), conn.acquire()))
  val s = server.use(s => s)
  println(s.serve())
