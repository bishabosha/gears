//> using scala 3.10.1
// A block over what a resource lent is returned from the resource's use, to be used when that is closed.
import language.experimental.captureChecking

import gears.async.*
import gears.async.default.given
import gears.async.streams.{Owned, Resource, Stream}

class Connection:
  def read(): Int = 1
  def close(): Unit = ()
class Framed(val under: Connection^):
  def size(): Int = under.read()

def test(using Async^): Unit =
  val conn = Resource.bracket(Connection())(_.close())
  val late = conn.use(c => Owned(Framed(c)))
  println(late.use(_.size()))
