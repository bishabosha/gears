//> using scala 3.10.1
// A secured connection is the result of the scope it was secured in, and the results are collected.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.tls.{SecureConnection, TlsClient, TlsServer}

def serve(listener: StreamServer^, server: TlsServer^)(using Async^): Unit =
  val all = Stream(()).repeat.evalMap(_ => Scope(server.secure(listener.accept()))).take(2).runToList
  println(all.map(_.read()))
