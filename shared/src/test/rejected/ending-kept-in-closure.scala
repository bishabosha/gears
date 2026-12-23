//> using scala 3.10.1
// A release leaves behind a function that has the token it is called with.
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

class Keeping(using Opening^) extends Scoped:
  var kept: () => Unit = () => ()
  def release()(using ending: Ending[this.type]^, a: Async^): Unit = kept = () => println(ending)
