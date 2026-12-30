//> using scala 3.10.1
// The control: datagram sockets, a FIFO and a pool, used as they may be. This one compiles.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.*
import gears.async.streams.{Buffers, Scope, StreamApp}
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
    def paired()(using s: Scope^, a: Async^): Pair^{s, clients} =
      Scope.extend(Pair(clients.connect(server.address), clients.connect(server.address)))
    Scope { val pair = paired(); println(pair.first.peer) }
    println(Scope(fifo.reader("/tmp/fifo").read().fold(0)(_.size)))
    println(Scope(Buffers.open(8192, 2)(summon[StreamApp.IoSupport].buffers()).count))

class Pair(val first: ConnectedDatagramSocket[IpSocketAddress]^, val second: ConnectedDatagramSocket[IpSocketAddress]^)
