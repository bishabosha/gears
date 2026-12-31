//> using scala 3.10.1
// A capability opened in one scope is made of what a shorter one releases, by what does not say so.
import language.experimental.captureChecking
import language.experimental.separationChecking

import gears.async.*
import gears.async.streams.Scope

class Cap(val n: Int) extends caps.SharedCapability:
  def use(): Int = n
class Over(under: Cap) extends caps.SharedCapability:
  def use(): Int = under.use()
def cap()(using s: Scope^, a: Async^): Cap^{s} = Scope.bracket(new Cap(1))(_ => ())

def hide(c: Cap): Over^ = new Over(c)

def test(using s: Scope^, a: Async^): Over^{s} = Scope.allowing[{s}]:
  val short = cap()
  Scope.bracket(using s)(hide(short))(_ => ())
