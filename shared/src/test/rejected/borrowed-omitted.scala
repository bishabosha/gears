//> using scala 3.10.1
// What is opened of something borrowed is said to be the scope's alone.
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

def test(using s: Scope^, a: Async^)(theirs: Connection^): Framed^{s} =
  Scope.borrowing[{theirs}](Framed(theirs))(_ => ())
