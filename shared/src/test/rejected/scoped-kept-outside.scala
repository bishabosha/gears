//> using scala 3.10.1
// A resource is kept in a variable outside its scope.
import language.experimental.captureChecking

import gears.async.*
import gears.async.default.given
import gears.async.streams.{Ending, Opening, Scope, Scoped}

class Session(using Opening^) extends Scoped:
  def read(): Int = 1
  def release()(using Ending[this.type]^, Async^): Unit = ()
class Framed(val under: Session^):
  def read(): Int = under.read()

def session()(using s: Scope^, a: Async^): Session^{s} = Scoped.open(new Session)

def test(using Async^): Int =
  var kept: Option[Session^] = None
  Scope:
    kept = Some(session())
  kept.get.read()
