//> using scala 3.10.1
// A secured connection is kept beyond the scope of the connection it was made over.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.tls.{SecureConnection, TlsClient, TlsServer}

def ask(client: TlsClient^, listener: StreamServer^)(using Async^): Unit =
  Scope:
    val secure = Scope(client.secure(listener.accept(), "localhost"))
    println(secure.read())
