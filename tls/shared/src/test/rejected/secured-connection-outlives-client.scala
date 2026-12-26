//> using scala 3.10.1
// A secured connection is kept beyond the scope of the client whose buffers it uses.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io}
import gears.async.streams.{Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.tls.{SecureConnection, TlsClient, TlsServer}

import gears.async.tls.Tls
def ask(plain: Connection^)(using Io[Interface], gears.async.streams.StreamApp.IoSupport, Async^): Unit =
  Scope:
    val secure = Scope(Tls.client().secure(plain, "localhost"))
    println(secure.read())
