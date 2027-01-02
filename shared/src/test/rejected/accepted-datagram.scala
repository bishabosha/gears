//> using scala 3.10.1
// The control: datagram sockets, a FIFO, used as they may be. This one compiles.
import language.experimental.captureChecking
import language.experimental.separationChecking

import gears.async.*
import gears.async.io.*
import gears.async.streams.{Scope, StreamApp}
import gears.async.streams.files.fifo
import gears.async.streams.net.{ConnectedDatagramSocket, udp}

def exchange(using Io[IpDatagrams & Fifos], StreamApp.IoSupport, Async^): Unit =
  Scope:
    val server = udp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
    val clients = udp.client(sockets = 4)
    // A socket of the client's, in a scope within the client's.
    val size = Scope { val socket = clients.connect(server.address); socket.receive().size }
    println(size + server.receive().bytes.size)
    server.receives.take(1).through(server.sends).foreachDrop
    // An opener made of one: typed by the scope, and by the client it is of.
    def paired[X^ >: {clients}]()(using s: Scope.Of[X]^, a: Async^): Pair^{s, clients} =
      Scope.extend[{clients}]:
        Pair(clients.connect[{X, s}](server.address), clients.connect[{X, s}](server.address))
    Scope { val pair = paired(); println(pair.first.peer) }
    println(Scope(fifo.reader("/tmp/fifo").read().fold(0)(_.size)))

class Pair(val first: ConnectedDatagramSocket[IpSocketAddress]^, val second: ConnectedDatagramSocket[IpSocketAddress]^)
