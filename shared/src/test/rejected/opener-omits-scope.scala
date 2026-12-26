//> using scala 3.10.1
// An opener leaves the scope out of the type of what it opens.
import language.experimental.captureChecking

import gears.async.*
import gears.async.default.given
import gears.async.streams.{Scope, Stream}

class Connection:
  def read(): Int = 1
  def close(): Unit = ()
class Server(val first: Connection^, val second: Connection^):
  def serve(): Int = first.read() + second.read()

def open()(using s: Scope^, a: Async^): Connection = Scope.bracket(Connection())(_.close())
