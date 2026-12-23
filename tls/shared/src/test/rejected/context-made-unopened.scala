//> using scala 3.10.1
// What a client's connections share is made with nothing to release it, by code of the module's own.
package gears.async.tls

import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Scope, StreamApp}

def test(using s: Scope^, a: Async^): Context^ = Platform.clientContext(TlsContext.system, null)
