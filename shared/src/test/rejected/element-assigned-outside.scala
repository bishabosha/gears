//> using scala 3.10.1
// A lent element is kept in a variable outside its stage.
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
  Stream.resource(conn).evalSink(c => kept = c).foreachDrop
