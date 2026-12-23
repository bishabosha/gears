//> using scala 3.10.1
// A variable is given to a scope and used after: the compiler (3.10.1, and nightly of 23 Dec 2026) lets go of what a variable holds.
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
  var c: Connection^ = connect()
  Scope.own(c)
  c.read()
