//> using scala 3.10.1
// Several resources opened as one, over something borrowed, with and without the type written.
import language.experimental.captureChecking
import language.experimental.separationChecking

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

def typed(theirs: Session^)(using s: Scope^, a: Async^): Over^{s, theirs} =
  Scope.extend[{theirs}]:
    session()
    Resource.open[{theirs}](new Over(theirs))

def untyped(theirs: Session^)(using s: Scope^, a: Async^): Int =
  val over = Scope.extend[{theirs}]:
    session()
    Resource.open[{theirs}](new Over(theirs))
  over.read()
