//> using scala 3.10.1
// The stream of a secured connection emits the connection itself.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.tls.{SecureConnection, TlsClient, TlsServer}

def serve(listener: StreamServer^, server: TlsServer^)(using Async^): Unit =
  val all = listener.sessions(c => Stream.scoped(Stream(server.secure(c)))).parJoin(4).take(2).runToList
  println(all.map(_.read()))
