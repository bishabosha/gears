//> using scala 3.10.1
// A connection is accepted in a scope that ends after its server's, and not used after: ending it still sends TLS's
// notice, from buffers that ended with the server.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io}
import gears.async.streams.{Scope, StreamApp}
import gears.async.streams.net.Connection
import gears.async.tls.{Tls, TlsContext}

def answer(plain: Connection^, context: TlsContext)(using Io[Interface], StreamApp.IoSupport, Async^): Unit =
  Scope: (outer, _) ?=>
    Scope:
      val server = Tls.server(context)
      server.secure(plain)(using outer)
      ()
