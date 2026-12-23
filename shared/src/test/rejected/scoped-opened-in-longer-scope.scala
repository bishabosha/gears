//> using scala 3.10.1
// A resource made in one scope is opened in one that outlives it.
import language.experimental.captureChecking

import gears.async.*
import gears.async.default.given
import gears.async.streams.{Ending, Scope, Scoped}

class Session(using Scope^) extends Scoped:
  def read(): Int = 1
  def release()(using Ending[this.type]^, Async^): Unit = ()
class Framed(val under: Session^):
  def read(): Int = under.read()

def session()(using s: Scope^, a: Async^): Session^{s} = Scoped.open(new Session)

def test(using s: Scope^, a: Async^): Session^{s} = Scope: inner ?=>
  Scoped.open(using s)(new Session(using inner))
