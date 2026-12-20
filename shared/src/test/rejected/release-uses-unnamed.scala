//> using scala 3.10.1
// A release uses something from outside the scope that the scope was not told of.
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

def test(outside: Connection^)(using Async^): Unit =
  Scope:
    Scope.bracket(Connection())(c => { outside.close(); c.close() })
    ()
