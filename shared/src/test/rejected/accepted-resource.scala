//> using scala 3.10.1
// What is made in a scope is used until the scope ends: by several, by what is made of it, and in an inner scope.
import language.experimental.captureChecking
import language.experimental.separationChecking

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
  def read(): Int = under.read()
  def release()(using Ending^, Async^): Unit =
    under.read()
    finish()
  private def finish()(using Ending^): Unit = ()
class Extended(using Opening^) extends Session:
  override def release()(using Ending^, Async^): Unit = super.release()

def several(using s: Scope^, a: Async^): Session^{s} = Scope.extend:
  session()
  session()

def used(using Async^): Int = Scope:
  val a = session()
  val framed = Framed(a)
  val over = Resource.open(new Over(a))
  val inner = Scope(session().read() + a.read())
  Resource.open(new Extended).read() + framed.read() + over.read() + inner

def shared(using Async^): Int = Async.group:
  Scope:
    val a = session()
    val one = Future(a.read())
    val two = Future(a.read())
    one.await + two.await

def lent(theirs: Session^)(using Async^): Int =
  Scope {
    val over = Resource.open[{theirs}](new Over(theirs))
    over.read()
  } + theirs.read()

def layered(theirs: Session^)(using s: Scope^, a: Async^): Over^{s, theirs} =
  Resource.open[{theirs}](new Over(theirs))
