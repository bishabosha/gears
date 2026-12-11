//> using scala 3.10.1
// The control: the connections a server accepts, secured and used as they may be. This one compiles.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Stream
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.tls.{SecureConnection, TlsServer}

def serve(listener: StreamServer, server: TlsServer)(using Async^): Unit =
  // Each secured and used by a future of its own, four at once.
  listener.accepts.parEvalSink(4)(accepted => server.secure(accepted).use(c => println(c.read()))).foreachDrop
  // Each as the stream of what it reads, secured where the stream is run, four run at once.
  val sizes = listener.accepts.map(server.secure(_).stream(c => Stream.untilNull(c.readOrNull()).map(_.size)))
  sizes.parJoin(4).take(8).foreachDrop
