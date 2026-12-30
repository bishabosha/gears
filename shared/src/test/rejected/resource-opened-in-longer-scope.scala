//> using scala 3.10.1
// A resource opened in one scope is made of what a shorter one releases.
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
  def release()(using Ending^, Async^): Unit = under.read()

def test(using s: Scope^, a: Async^): Over^{s} = Scope:
  val short = session()
  Resource.open(using s)(new Over(short))
