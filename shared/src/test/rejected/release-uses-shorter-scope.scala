//> using scala 3.10.1
// The release of what an outer scope opens uses what an inner scope opened, which has ended by then.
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
  Scope:
    val short = open()
    Scope.bracket(using outer)(Connection())(c => { short.close(); c.close() })
    ()
