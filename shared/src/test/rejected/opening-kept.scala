//> using scala 3.10.1
// The token to make a resource with is kept beyond the opening.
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

def test(using Async^): Unit = Scope:
  var kept: Option[Opening^] = None
  Resource.open { o ?=>
    kept = Some(o)
    new Session
  }
  ()
