//> using scala 3.10.1
// What a scope closes is closed by what is left to do when it ends.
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
  val c = Scope.own(connect())
  Scope.defer(c.close())
