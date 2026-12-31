//> using scala 3.10.1
// The control: a pool that opens with something shared, and is leased from. This one compiles.
import language.experimental.captureChecking
import language.experimental.separationChecking

import gears.async.*
import gears.async.streams.{Pool, Scope}
import scala.concurrent.duration.*

class Network extends caps.SharedCapability:
  def connect(key: String): Int = key.length

class Connection(network: Network^):
  def read(): Int = network.connect("a")

def test(network: Network^)(using Async^): Unit =
  Scope:
    val pool = Pool[String, Connection](1.minute, 2)((key: String) => (s: Scope^, a: Async^) ?=> Connection(network))
    Scope:
      val lease = pool.lease("a")
      println(lease.value.read())
      lease.keep()
