//> using scala 3.10.1
// The stream of a secured connection emits the connection itself.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Stream
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.tls.{SecureConnection, TlsServer}

def serve(listener: StreamServer, server: TlsServer)(using Async^): Unit =
  val all = listener.accepts.map(accepted => server.secure(accepted).stream(c => Stream(c))).parJoin(4).runToList
  println(all.map(_.read()))
