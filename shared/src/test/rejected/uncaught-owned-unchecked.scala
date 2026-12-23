//> using scala 3.10.1
// What was only lent is given to a scope, in a file that does not ask for separation to be checked.
import language.experimental.captureChecking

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

def test(lent: Connection^)(using Async^): Int = Scope:
  Scope.own(lent).read()
