//> using scala 3.10.1
// A release hands the token it is called with to a future of a group that outlives the call: a Future does not say what it uses.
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

class Keeping(using Opening^)(using outer: Async.Spawn^) extends Scoped:
  def release()(using ending: Ending[this.type]^, a: Async^): Unit =
    Future(println(ending))(using outer, outer)
    ()
