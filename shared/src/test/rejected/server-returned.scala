//> using scala 3.10.1
// A server is returned from the scope it listens in.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Chunk, Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}

def bound(using gears.async.io.Io[gears.async.io.IpStreams], gears.async.streams.StreamApp.IoSupport, Async^): Unit =
  import gears.async.io.*
  val listening = Scope(gears.async.streams.net.tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0)))
  println(listening.address)
