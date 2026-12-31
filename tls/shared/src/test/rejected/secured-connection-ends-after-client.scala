//> using scala 3.10.1
// A connection is secured in a scope that ends after its client's, and not used after: ending it still sends TLS's
// notice, from buffers that ended with the client.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io}
import gears.async.streams.{Scope, StreamApp}
import gears.async.streams.net.Connection
import gears.async.tls.Tls

def ask(plain: Connection^)(using Io[Interface], StreamApp.IoSupport, Async^): Unit =
  Scope: (outer, _) ?=>
    Scope:
      val client = Tls.client()
      client.secure(plain, "localhost")(using outer)
      ()
