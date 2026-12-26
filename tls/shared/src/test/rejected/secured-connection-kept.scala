//> using scala 3.10.1
// A secured connection is kept in a variable outside the scope it was secured in.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.tls.{SecureConnection, TlsClient, TlsServer}

def serve(listener: StreamServer^, server: TlsServer^, first: SecureConnection^)(using Async^): Unit =
  var kept: SecureConnection^ = first
  Scope { kept = server.secure(listener.accept()) }
  println(kept.read())
