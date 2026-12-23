//> using scala 3.10.1
// What was given to a scope is used as what it was before.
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

def test(using Async^): Int = Scope:
  val c = connect()
  val f = new Framed(c)
  Scope.own(c)
  f.read()
