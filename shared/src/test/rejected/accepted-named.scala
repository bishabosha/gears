//> using scala 3.10.1
// The control for what a scope is told of: these compile.
import language.experimental.captureChecking

import gears.async.*
import gears.async.default.given
import gears.async.streams.Scope

class Connection:
  def read(): Int = 1
  def close(): Unit = ()
class Framed(val under: Connection^):
  def read(): Int = under.read()
  def close(): Unit = under.close()

def open()(using s: Scope^, a: Async^): Connection^{s} = Scope.bracket(Connection())(_.close())

def test(outside: Connection^)(using outer: Scope^, a: Async^): Unit =
  // Made of something else of the same scope, and released with it.
  val mine = open()
  println(Scope.bracket(Framed(mine))(f => { mine.read(); f.close() }).read())
  // Made of, and released with, what the scope names.
  Scope.allowing[{outside}]:
    println(Scope.bracket(Framed(outside))(_ => outside.close()).read())
  // An outer scope's, named by an inner one.
  Scope.allowing[{mine}]:
    println(Scope.bracket(Framed(mine))(_.close()).read())
  // Borrowed, and said to be.
  def framed(theirs: Connection^)(using s: Scope^, a: Async^): Framed^{s, theirs} =
    Scope.borrowing(theirs)(Framed(theirs))(_ => ())
  println(framed(outside).read())
