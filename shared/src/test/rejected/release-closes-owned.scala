//> using scala 3.10.1
// A release closes what is under what it releases, which the scope closes.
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
  Scope.bracket(new Framed(c))(_.under.close())
  ()
