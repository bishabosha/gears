//> using scala 3.10.1
// A release leaves behind a function that has the token it is called with.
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

class Keeping(using Opening^) extends Resource:
  var kept: () => Unit = () => ()
  def release()(using ending: Ending^, a: Async^): Unit = kept = () => println(ending)
