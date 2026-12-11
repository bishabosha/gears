//> using scala 3.10.1
// A secured connection is kept in a variable outside its use.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Stream
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.tls.{SecureConnection, TlsServer}

def serve(listener: StreamServer, server: TlsServer)(using Async^): Unit =
  var kept: SecureConnection | Null = null
  listener.accepts.evalSink(accepted => server.secure(accepted).use(c => kept = c)).foreachDrop
  println(kept.nn.read())
