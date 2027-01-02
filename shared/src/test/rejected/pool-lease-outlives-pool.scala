//> using scala 3.10.1
// What a pool lends is lent for a longer scope than the pool's, and used once the pool, and what it opens with, is gone.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Pool, Scope}
import scala.concurrent.duration.*

class Connection:
  def read(): Int = 1

def test(using Async^): Unit =
  Scope: (outer, _) ?=>
    val lease = Scope:
      val pool = Pool[String, Connection](1.minute, 2)((key: String) => (s: Scope^, a: Async^) ?=> Connection())
      pool.lease("a")(using outer)
    println(lease.value.read())
