//> using scala 3.10.1
// What a scope opens is made of something from outside it that the scope was not told of.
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
    println(Scope.bracket(Framed(outside))(_ => ()).read())
