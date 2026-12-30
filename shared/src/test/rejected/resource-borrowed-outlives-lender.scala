//> using scala 3.10.1
// A resource opened in a longer scope over what a shorter one releases is used beyond that.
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

def test(using s: Scope^, a: Async^): Int =
  val kept = Scope:
    val short = session()
    Resource.open[{short}](using s)(new Over(short))
  kept.read()
