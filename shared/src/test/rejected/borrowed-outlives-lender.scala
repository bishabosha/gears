//> using scala 3.10.1
// What an outer scope opens of something borrowed from an inner one leaves the inner one.
import language.experimental.captureChecking

import gears.async.*
import gears.async.default.given
import gears.async.streams.Scope

class Connection:
  def read(): Int = 1
  def close(): Unit = ()
class Framed(val under: Connection^):
  def read(): Int = under.read()
  def close(): Unit = under.close()

def open()(using s: Scope^, a: Async^): Connection^{s} = Scope.bracket(Connection())(_.close())

def test(using outer: Scope^, a: Async^): Unit =
  val kept = Scope:
    val short = open()
    Scope.borrowing[{short}](using outer)(Framed(short))(_ => ())
  println(kept.read())
