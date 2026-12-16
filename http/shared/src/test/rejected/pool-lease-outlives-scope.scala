//> using scala 3.10.1
// What a pool lends is used after the scope it was lent for, when it is another borrower's.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def borrow(pool: Pool[String, Connection]^)(using Async^): Unit =
  val lease = Scope(pool.lease("a"))
  println(lease.value.read())
