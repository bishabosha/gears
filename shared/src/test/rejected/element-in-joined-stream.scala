//> using scala 3.10.1
// A stream that reads a lent element is run by an ordinary parallel stage, which the element is not lent to.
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
  val ns = Stream.resource(conn).map(c => Stream(1).map(_ => c.read())).parJoin(2).runToList
  println(ns)
