//> using scala 3.10.1
// An opener of a secured connection leaves the connection underneath out of its type.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Scope, Stream}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.tls.{SecureConnection, TlsClient, TlsServer}

def opened(client: TlsClient^, plain: Connection^)(using s: Scope^, a: Async^): SecureConnection^{s, client} =
  client.secure(plain, "localhost")
