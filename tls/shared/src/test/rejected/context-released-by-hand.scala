//> using scala 3.10.1
// What a client's connections share is released before the client's scope ends, by code of the module's own.
package gears.async.tls

import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Scope, StreamApp}

def test(using s: Scope^, a: Async^): Unit =
  val context = gears.async.streams.Resource.open(Platform.clientContext(TlsContext.system, null))
  context.release()
