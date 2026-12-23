//> using scala 3.10.1
// What a scope is given is used until the scope ends: by several, by what is made of it, and in an inner scope.
import language.experimental.captureChecking
import language.experimental.separationChecking

import gears.async.*
import gears.async.default.given
import gears.async.streams.Scope

class Connection extends Scope.Owned:
  def read(): Int = 1
  consume def close()(using Async^): Unit = ()
class Framed(val under: Connection^):
  def read(): Int = under.read()
  def finish(): Unit = ()

def connect(): Connection^ = new Connection

def opened(using s: Scope^, a: Async^): Connection^{s} = Scope.own(connect())

def handed(consume c: Connection^)(using s: Scope^, a: Async^): Connection^{s} = Scope.own(c)

def framed(using s: Scope^, a: Async^): Framed^{s} = Scope.extend:
  val c = Scope.own(connect())
  Scope.bracket(new Framed(c))(_.finish())

def used(using Async^): Int = Scope:
  val before = connect()
  before.read()
  val c = Scope.own(before)
  val f = Scope.bracket(new Framed(c))(_.finish())
  Scope.defer { c.read(); () }
  val inner = Scope:
    val other = Scope.own(connect())
    other.read() + c.read()
  inner + f.read() + c.read()

def shared(using Async^): Int = Async.group:
  Scope:
    val c = Scope.own(connect())
    val one = Future(c.read())
    val two = Future(c.read())
    one.await + two.await

def lent(theirs: Connection^)(using Async^): Int =
  Scope {
    val f = Scope.borrowing(theirs)(new Framed(theirs))(_.finish())
    f.read()
  } + theirs.read()

def closedOrGiven(give: Boolean)(using Async^): Int = Scope:
  val c = connect()
  if give then Scope.own(c).read()
  else
    c.close()
    0
