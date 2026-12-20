//> using scala 3.10.1
// What one scope opens is made of what another opened, and nothing says which ends first.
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

def test(using one: Scope^, other: Scope^, a: Async^)(theirs: Connection^{other}): Framed^{one} =
  Scope.bracket(using one)(Framed(theirs))(_.close())
