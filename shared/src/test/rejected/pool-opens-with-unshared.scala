//> using scala 3.10.1
// A pool opens with something that is one user's at a time, and lends what it opens to many.
import language.experimental.captureChecking
import language.experimental.separationChecking

import gears.async.*
import gears.async.streams.{Pool, Scope}
import scala.concurrent.duration.*

class Wire extends caps.ExclusiveCapability:
  def read(): Int = 1

class Connection(wire: Wire^):
  def read(): Int = wire.read()

def test(wire: Wire^)(using Async^): Unit =
  Scope:
    val pool = Pool[String, Connection](1.minute, 2)((key: String) => (s: Scope^, a: Async^) ?=> Connection(wire))
    Scope(println(pool.lease("a").value.read()))
