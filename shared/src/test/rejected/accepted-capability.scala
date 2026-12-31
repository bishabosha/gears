//> using scala 3.10.1
// The control: capabilities opened in a scope, one of them made of the other, and of what is said. This one compiles.
import language.experimental.captureChecking
import language.experimental.separationChecking

import gears.async.*
import gears.async.streams.Scope

class Cap(val n: Int) extends caps.SharedCapability:
  def use(): Int = n
class Over(under: Cap) extends caps.SharedCapability:
  def use(): Int = under.use()
def cap()(using s: Scope^, a: Async^): Cap^{s} = Scope.bracket(new Cap(1))(_ => ())

def test(using Async^): Int = Scope:
  val c = cap()
  val o = Scope.bracket(new Over(c))(o => o.use(): Unit)
  c.use() + o.use()

def named(other: Cap)(using s: Scope^, a: Async^): Over^{s, other} =
  Scope.bracket[{other}](new Over(other))(_ => ())
