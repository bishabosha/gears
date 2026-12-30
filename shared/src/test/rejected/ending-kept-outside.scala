//> using scala 3.10.1
// A release hands the token it is called with to something that outlives it.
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

class Keeping(all: scala.collection.mutable.Buffer[AnyRef])(using Opening^) extends Resource:
  def release()(using ending: Ending^, a: Async^): Unit = all += ending
