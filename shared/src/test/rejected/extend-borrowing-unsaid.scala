//> using scala 3.10.1
// What several resources are opened over is not all said.
import language.experimental.captureChecking

import gears.async.*
import gears.async.default.given
import gears.async.streams.{Scope, Resource}
import gears.async.streams.Resource.Opening

class Session(using Opening^) extends Resource:
  def read(): Int = 1
  def release()(using Ending^, Async^): Unit = ()
class Framed(val under: Session^):
  def read(): Int = under.read()

def session()(using s: Scope^, a: Async^): Session^{s} = Resource.open(new Session)

class Over(under: Session^)(using Opening^) extends Resource:
  def read(): Int = under.read()
  def release()(using Ending^, Async^): Unit = under.read()

def test(theirs: Session^, other: Session^)(using s: Scope^, a: Async^): Over^{s, theirs, other} =
  Scope.extend[{theirs}]:
    session()
    Resource.open[{other}](new Over(other))
