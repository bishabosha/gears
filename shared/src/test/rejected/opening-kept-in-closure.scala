//> using scala 3.10.1
// A function that makes more resources is kept beyond the opening.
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

def test(using Async^): Unit = Scope:
  var more: () => Unit = () => ()
  Scoped.open { o ?=>
    more = () => { new Session; () }
    new Session
  }
  ()
