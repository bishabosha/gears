//> using scala 3.10.1
// What a resource opened over something borrowed is made of is left out of its type.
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

class Over(under: Session^)(using Opening^) extends Scoped:
  def read(): Int = under.read()
  def release()(using Ending[this.type]^, Async^): Unit = under.read()

def test(theirs: Session^)(using s: Scope^, a: Async^): Over^{s} =
  Scoped.borrowing(theirs)(new Over(theirs))
