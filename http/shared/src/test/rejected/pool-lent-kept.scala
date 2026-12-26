//> using scala 3.10.1
// What a pool lends is kept in a variable outside the scope it was lent for.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def borrow(pool: Pool[String, Connection]^)(using Async^): Unit =
  var kept: Option[Connection] = None
  Scope { kept = Some(pool.lease("a").value) }
  println(kept.map(_.read()))
