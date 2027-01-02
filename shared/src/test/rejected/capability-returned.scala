//> using scala 3.10.1
// A capability opened in a scope is kept after it.
import language.experimental.captureChecking
import language.experimental.separationChecking

import gears.async.*
import gears.async.streams.Scope

class Cap(val n: Int) extends caps.SharedCapability:
  def use(): Int = n
class Over(under: Cap) extends caps.SharedCapability:
  def use(): Int = under.use()
def cap()(using s: Scope^, a: Async^): Cap^{s} = Scope.bracket(new Cap(1))(_ => ())

def test(using Async^): Int =
  val c = Scope(cap())
  c.use()
