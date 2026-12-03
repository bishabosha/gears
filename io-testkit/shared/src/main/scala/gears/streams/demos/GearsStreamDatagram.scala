package gears.streams.demos

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpDatagrams
import gears.async.io.IpSocketAddress
import gears.async.io.UnixAddress
import gears.async.io.UnixDatagrams
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.Text
import gears.async.streams.net.ConnectedDatagramSocket
import gears.async.streams.net.DatagramSocket
import gears.async.streams.net.udp
import gears.async.streams.net.unix

import java.io.IOException
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeoutException
import scala.concurrent.duration.*

/** `GearsDatagram` with the streams: a bound socket's packets are a stream, each with its sender, and sending is a
  * pipe, so that an echo server is the one put through the other.
  */
object GearsStreamDatagram {

  /** How long the client waits for its reply: UDP says nothing of a packet that was lost. */
  private val ReplyLimit = 5.seconds

  private def report(message: String)(using support: StreamApp.IoSupport): Stream[Nothing] =
    Stream.evalSink(support.console.printLine(message))

  // Client

  /** Exchanges a packet with an IP datagram server; connecting gives the socket a port of its own for the reply. */
  def run(address: IpSocketAddress, message: String)(using
      io: Io[IpDatagrams],
      async: Async,
      support: StreamApp.IoSupport
  ): Unit = exchange(udp.connect(address), message)

  /** Exchanges a packet with a Unix datagram server; a Unix datagram client binds a path of its own for the reply. */
  def run(sock: String, localSock: String, message: String)(using
      io: Io[UnixDatagrams],
      async: Async,
      support: StreamApp.IoSupport
  ): Unit = {
    require(sock != localSock, "The client and server socket paths must be different")
    exchange(unix.connectDatagram(UnixAddress(sock), UnixAddress(localSock)), message)
  }

  /** Sends `message` and prints the first packet that comes back, within the limit. */
  private def exchange[Address](connecting: Resource[ConnectedDatagramSocket[Address]], message: String)(using
      io: Io[?],
      async: Async,
      support: StreamApp.IoSupport
  ): Unit = {
    import support.console.printLine
    Stream
      .resource(connecting)
      .flatMap { socket =>
        val request = Text.encode(message, StandardCharsets.UTF_8)
        val sending = report(s"Connected datagram socket to ${socket.peer}") ++
          Stream(request).through(socket.sends) ++
          report(s"Sent datagram of ${request.size} bytes.")
        val receiving = socket.receives
          .take(1)
          .evalSink { reply =>
            printLine(s"Received datagram of ${reply.size} bytes: `${Text.decode(reply, StandardCharsets.UTF_8)}`")
          }
        sending.merge(receiving) // the reply is awaited as the request goes out
      }
      .timeout(ReplyLimit)
      .handleErrorWith {
        case _: TimeoutException => throw new IOException(s"No reply within $ReplyLimit")
        case e                   => throw e
      }
      .foreachDrop
  }

  // Server

  /** Echoes each packet on an IP datagram socket to its sender. */
  def serve(address: IpSocketAddress)(using io: Io[IpDatagrams], async: Async, support: StreamApp.IoSupport): Unit =
    echo(udp.bind(address))

  /** Echoes each packet on a Unix datagram socket to its sender. */
  def serve(address: UnixAddress)(using io: Io[UnixDatagrams], async: Async, support: StreamApp.IoSupport): Unit =
    echo(unix.bindDatagram(address))

  /** The server: each packet received goes back to whoever sent it, the next received once it has gone. */
  private def echo[Address](binding: Resource[DatagramSocket[Address]])(using
      async: Async,
      support: StreamApp.IoSupport
  ): Unit = {
    import support.console.printLine
    Stream
      .resource(binding)
      .flatMap { socket =>
        val echoing = socket.receives
          .evalMap { packet =>
            val text = Text.decode(packet.bytes, StandardCharsets.UTF_8)
            printLine(s"Received datagram of ${packet.bytes.size} bytes from ${packet.remote}: `$text`")
            packet // back to its sender
          }
          .through(socket.sends)
        report(s"Datagram socket ${socket.address} is now waiting for messages.") ++ echoing
      }
      .foreachDrop
  }
}
