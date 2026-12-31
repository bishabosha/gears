//> using scala 3.10.1
// What a pool opens keeps the `Async` of whoever it was opened for, and is lent to others after that one has ended.
import language.experimental.captureChecking

import gears.async.*
import gears.async.default.given
import gears.async.streams.{Pool, Scope}
import scala.concurrent.duration.*

class Connection(async: Async^):
  def await(source: Future[Int]): Int = source.await(using async)

def test(using Async^): Unit =
  Scope:
    val pool = Pool[String, Connection](1.minute, 2)((key: String) => (s: Scope^, a: Async^) ?=> Connection(a))
    Scope(println(pool.lease("a").value))
