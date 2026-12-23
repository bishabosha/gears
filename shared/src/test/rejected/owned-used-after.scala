//> using scala 3.10.1
// What was given to a scope that has ended is used.
import language.experimental.captureChecking
import language.experimental.separationChecking

import gears.async.*
import gears.async.default.given
import gears.async.streams.Scope

class Connection extends Scope.Owned:
  def read(): Int = 1
  consume def close()(using Async^): Unit = ()
class Framed(val under: Connection^):
  def read(): Int = under.read()
  def finish(): Unit = ()

def connect(): Connection^ = new Connection

def test(using Async^): Int =
  val c = connect()
  val read = Scope(Scope.own(c).read())
  read + c.read()
