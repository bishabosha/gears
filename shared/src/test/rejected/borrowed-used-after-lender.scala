//> using scala 3.10.1
// What is borrowed is used after its lender was closed.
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

def test(using s: Scope^, a: Async^): Int =
  val c = connect()
  val f = Scope.borrowing(c)(new Framed(c))(_.finish())
  c.close()
  f.read()
