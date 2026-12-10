//> using scala 3.10.1
// What a resource lent is kept in a variable outside its use.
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
  var kept: Connection^ = Connection()
  conn.use(c => kept = c)
