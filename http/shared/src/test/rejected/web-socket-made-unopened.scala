//> using scala 3.10.1
// A web socket is made with nothing to release it, by code of the module's own.
package gears.async.http

import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.net.Connection

def test(connection: Connection^, inflater: Compressed.Windowed^)(using Async^): WebSocket^{connection, inflater} =
  new WebSocket(connection, client = true, None, 1024, inflater)
