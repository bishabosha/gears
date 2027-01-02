//> using scala 3.10.1
// The control: the connections a server accepts, secured and used as they may be. This one compiles.
import language.experimental.captureChecking
import language.experimental.separationChecking

import gears.async.*
import gears.async.io.{Interface, Io}
import gears.async.streams.{Scope, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.tls.{SecureConnection, Tls, TlsClient, TlsServer}

def serve(listener: StreamServer^, server: TlsServer^)(using Async^): Unit =
  // Each accepted, secured and used by a future of its own, four at once.
  Stream(()).repeat
    .parEvalSink(4)(_ => Scope { val c = server.secure(listener.accept()); println(c.read()) })
    .foreachDrop
  // Each as the stream of what it reads, secured where the stream is run, four run at once.
  val sizes = listener.sessions(c => Stream.scoped(Stream.untilNull(server.secure(c).readOrNull()).map(_.size)))
  sizes.parJoin(4).take(8).foreachDrop

// A client's connection, secured in the scope the plain one was opened in, or in one within it.
def ask(client: TlsClient^, plain: Connection^)(using Async^): Unit =
  println(Scope(client.secure(plain, "localhost").read()))
def opened[X^](client: TlsClient^{X}, plain: Connection^)(using
    s: Scope.Of[X]^{plain, caps.any},
    a: Async^
): SecureConnection^{s, plain, client} =
  client.secure(plain, "localhost")
// Or in the client's own.
def own(plain: Connection^)(using Io[Interface], StreamApp.IoSupport, Async^): Unit =
  Scope:
    val client = Tls.client()
    println(client.secure(plain, "localhost").read())
    println(plain.peerAddress)
