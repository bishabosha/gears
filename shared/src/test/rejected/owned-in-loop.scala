//> using scala 3.10.1
// One thing is given to a scope over and over.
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

def test(using Async^): Unit = Scope:
  val c = connect()
  var i = 0
  while i < 2 do
    Scope.own(c)
    i += 1
