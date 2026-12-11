//> using scala 3.10.1
// A secured connection is the result of its use, and the results are collected.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Stream
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.tls.{SecureConnection, TlsServer}

def serve(listener: StreamServer, server: TlsServer)(using Async^): Unit =
  val all: List[SecureConnection] = listener.accepts.evalMap(accepted => server.secure(accepted).use(c => c)).runToList
  println(all.map(_.read()))
