package gears.io.demos

import gears.async.Async
import gears.async.io.Backend
import gears.async.io.Blocking
import gears.async.io.Fifos
import gears.async.io.Io
import gears.async.io.IpDatagrams
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.Pipes
import gears.async.io.Protocol
import gears.async.io.Resolving
import gears.async.io.UnixAddress
import gears.async.io.UnixDatagrams
import gears.async.io.UnixStreams
import gears.async.io.testkit.BufferArena
import gears.async.streams.Scope
import gears.async.streams.StreamApp
import gears.io.testkit.SimpleIO
import gears.streams.demos.GearsHappyEyeballs
import gears.streams.demos.GearsStreamKeyValue
import gears.streams.demos.GearsStreamServerSocket
import gears.streams.demos.GearsStreamSocket

import java.nio.ByteBuffer
import scala.concurrent.duration.*

import mainargs.{ParserForClass, ParserForMethods, arg, main}

/** Which of a main application's backends a demo runs on: `--backend <name>`, one of those its `DemoBackends` offers,
  * or its default when not given. Every command takes it, so every command has the flag.
  */
@main
final case class BackendChoice(
    @arg(doc = "the backend to run on, one of those this application offers; its default when not given")
    backend: Option[String] = None
)

object BackendChoice {
  implicit val parser: ParserForClass[BackendChoice] = ParserForClass[BackendChoice]
}

/** The gears demos' command line, the same for every backend: a backend's main application makes one over the backends
  * it offers and runs it (`main`). The demos know only the `gears.async.io` interface, each taking the `Io` and `Async`
  * it runs with; this is where each command checks that the backend chosen has the capabilities its demo needs, which a
  * backend without them, such as the reference backend without FIFOs or Unix datagram sockets, fails with a message
  * saying so, and then runs the demo with the backend's `DemoRunner`, the main application's, which is what starts a
  * run.
  */
class DemoCommands(backends: DemoBackends) {

  private def streams(choice: BackendChoice): DemoRunner[UnixStreams & IpStreams] =
    backends.needing(choice.backend, "Unix and IP stream sockets") { case b: (UnixStreams & IpStreams) => b }

  @main
  def fileRead(@arg fifo: String, choice: BackendChoice): Unit = {
    backends.needing(choice.backend, "FIFOs") { case b: Fifos => b }.run(GearsFileRead.run(fifo))
  }
  @main
  def fileWrite(@arg fifo: String, @arg(short = 'm') message: String, choice: BackendChoice): Unit = {
    backends.needing(choice.backend, "FIFOs") { case b: Fifos => b }.run(GearsFileWrite.run(fifo, message))
  }
  @main(name = "stream-file-read", doc = "file-read with the streams: a FIFO's bytes a stream, run for each writer")
  def streamFileRead(@arg fifo: String, choice: BackendChoice): Unit = {
    backends
      .needing(choice.backend, "FIFOs") { case b: Fifos => b }
      .run(gears.streams.demos.GearsStreamFile.read(fifo)(using support = streamSupport))
  }
  @main(name = "stream-file-write", doc = "file-write with the streams: the message, repeated, into a FIFO")
  def streamFileWrite(@arg fifo: String, @arg(short = 'm') message: String, choice: BackendChoice): Unit = {
    backends
      .needing(choice.backend, "FIFOs") { case b: Fifos => b }
      .run(gears.streams.demos.GearsStreamFile.write(fifo, message)(using support = streamSupport))
  }
  @main(
    name = "stream-file",
    doc = "A regular file with the streams: written from a stream, read back as lines, and in blocks read at once"
  )
  def streamFile(@arg lines: Int = 10000, @arg parallelism: Int = 4, choice: BackendChoice): Unit = {
    backends
      .needing(choice.backend, "regular files") { case b: gears.async.io.RegularFiles => b }
      .run(gears.streams.demos.GearsStreamFile.run(lines, parallelism)(using support = streamSupport))
  }
  @main
  def timer(choice: BackendChoice): Unit = {
    backends.named(choice.backend)._2.run(GearsTimer.run())
  }
  @main(
    name = "wait-to-end",
    doc = "Waits until the process is told to end, printing when it starts, unwinds and (it must not) returns"
  )
  def waitToEnd(
      @arg(doc = "what the program does meanwhile: await, busy, yields or stuck") how: String = "await",
      choice: BackendChoice
  ): Unit = {
    try backends.named(choice.backend)._2.run(GearsWaitToEnd.run(how))
    finally println("returned")
  }
  @main(
    name = "quic-timers",
    doc = "QUIC's acknowledgement-delay and idle timers on one deadline timer per connection, moved per packet"
  )
  def quicTimers(
      @arg connections: Int = 8,
      @arg packets: Int = 101,
      @arg(name = "interval-micros") intervalMicros: Int = 2000,
      choice: BackendChoice
  ): Unit = {
    backends
      .needing(choice.backend, "IP datagram sockets") { case b: IpDatagrams => b }
      .run(GearsQuicTimers.run(connections, packets, intervalMicros.micros))
  }
  @main(
    name = "stream-quic-timers",
    doc = "quic-timers with the streams: connections grouped off one socket, each a stream of packets and expiries"
  )
  def streamQuicTimers(
      @arg connections: Int = 8,
      @arg packets: Int = 101,
      @arg(name = "interval-micros") intervalMicros: Int = 2000,
      choice: BackendChoice
  ): Unit = {
    backends
      .needing(choice.backend, "IP datagram sockets") { case b: IpDatagrams => b }
      .run(
        gears.streams.demos.GearsStreamQuicTimers.run(connections, packets, intervalMicros.micros)(using
          support = streamSupport
        )
      )
  }
  @main
  def sockServe(@arg sock: String, choice: BackendChoice): Unit = {
    streams(choice).run(GearsServerSocket.run(sock))
  }
  @main
  def sock(@arg sock: String, choice: BackendChoice): Unit = {
    streams(choice).run(GearsSocket.run(sock))
  }
  @main(name = "sock4-serve")
  def sock4Serve(@arg host: String = "127.0.0.1", @arg port: Int = 9999, choice: BackendChoice): Unit = {
    ipStreams(choice).run(GearsServerSocket.run(ipAddress(host, port, Protocol.IPv4)))
  }
  @main(name = "sock4")
  def sock4(@arg host: String = "127.0.0.1", @arg port: Int = 9999, choice: BackendChoice): Unit = {
    ipStreams(choice).run(GearsSocket.run(ipAddress(host, port, Protocol.IPv4)))
  }
  @main(name = "sock6-serve")
  def sock6Serve(@arg host: String = "::1", @arg port: Int = 9999, choice: BackendChoice): Unit = {
    ipStreams(choice).run(GearsServerSocket.run(ipAddress(host, port, Protocol.IPv6)))
  }
  @main(name = "sock6")
  def sock6(@arg host: String = "::1", @arg port: Int = 9999, choice: BackendChoice): Unit = {
    ipStreams(choice).run(GearsSocket.run(ipAddress(host, port, Protocol.IPv6)))
  }
  @main(
    name = "stream-serve",
    doc = "sock-serve with the streams: the connections a stream, and each one a stream through the framing"
  )
  def streamServe(@arg sock: String, choice: BackendChoice): Unit = {
    streams(choice).run(GearsStreamServerSocket.run(UnixAddress(sock))(using support = streamSupport))
  }
  @main(name = "stream", doc = "sock with the streams: the client of stream-serve, and of sock-serve")
  def stream(
      @arg sock: String,
      @arg(short = 'm') message: String = GearsStreamSocket.Request,
      choice: BackendChoice
  ): Unit = {
    streams(choice).run(GearsStreamSocket.run(UnixAddress(sock), message)(using support = streamSupport))
  }
  @main(
    name = "stream4-serve",
    doc = "sock4-serve with the streams: the connections a stream, and each one a stream through the framing"
  )
  def stream4Serve(@arg host: String = "127.0.0.1", @arg port: Int = 9999, choice: BackendChoice): Unit = {
    ipStreams(choice).run(
      GearsStreamServerSocket.run(ipAddress(host, port, Protocol.IPv4))(using support = streamSupport)
    )
  }
  @main(name = "stream4", doc = "sock4 with the streams: the client of stream4-serve, and of sock4-serve")
  def stream4(
      @arg host: String = "127.0.0.1",
      @arg port: Int = 9999,
      @arg(short = 'm') message: String = GearsStreamSocket.Request,
      choice: BackendChoice
  ): Unit = {
    ipStreams(choice).run(
      GearsStreamSocket.run(ipAddress(host, port, Protocol.IPv4), message)(using support = streamSupport)
    )
  }
  @main(name = "stream6-serve", doc = "sock6-serve with the streams")
  def stream6Serve(@arg host: String = "::1", @arg port: Int = 9999, choice: BackendChoice): Unit = {
    ipStreams(choice).run(
      GearsStreamServerSocket.run(ipAddress(host, port, Protocol.IPv6))(using support = streamSupport)
    )
  }
  @main(name = "stream6", doc = "sock6 with the streams: the client of stream6-serve, and of sock6-serve")
  def stream6(
      @arg host: String = "::1",
      @arg port: Int = 9999,
      @arg(short = 'm') message: String = GearsStreamSocket.Request,
      choice: BackendChoice
  ): Unit = {
    ipStreams(choice).run(
      GearsStreamSocket.run(ipAddress(host, port, Protocol.IPv6), message)(using support = streamSupport)
    )
  }
  @main(name = "stream-kv-serve", doc = "kv-serve with the streams: each session a stream of batches of replies")
  def streamKvServe(@arg sock: String, choice: BackendChoice): Unit = {
    streams(choice).run(GearsStreamKeyValue.serve(UnixAddress(sock))(using support = streamSupport))
  }
  @main(name = "stream-kv", doc = "kv with the streams: the client of stream-kv-serve, and of kv-serve")
  def streamKv(@arg sock: String, @arg count: Int = 1000, choice: BackendChoice): Unit = {
    streams(choice).run(GearsStreamKeyValue.run(UnixAddress(sock), count)(using support = streamSupport))
  }
  @main(name = "stream-kv4-serve", doc = "kv4-serve with the streams")
  def streamKv4Serve(@arg host: String = "127.0.0.1", @arg port: Int = 9999, choice: BackendChoice): Unit = {
    ipStreams(choice).run(
      GearsStreamKeyValue.serve(ipAddress(host, port, Protocol.IPv4))(using support = streamSupport)
    )
  }
  @main(name = "stream-kv4", doc = "kv4 with the streams: the client of stream-kv4-serve, and of kv4-serve")
  def streamKv4(
      @arg host: String = "127.0.0.1",
      @arg port: Int = 9999,
      @arg count: Int = 1000,
      choice: BackendChoice
  ): Unit = {
    ipStreams(choice).run(
      GearsStreamKeyValue.run(ipAddress(host, port, Protocol.IPv4), count)(using support = streamSupport)
    )
  }
  @main(name = "stream-kv6-serve", doc = "kv6-serve with the streams")
  def streamKv6Serve(@arg host: String = "::1", @arg port: Int = 9999, choice: BackendChoice): Unit = {
    ipStreams(choice).run(
      GearsStreamKeyValue.serve(ipAddress(host, port, Protocol.IPv6))(using support = streamSupport)
    )
  }
  @main(name = "stream-kv6", doc = "kv6 with the streams: the client of stream-kv6-serve, and of kv6-serve")
  def streamKv6(
      @arg host: String = "::1",
      @arg port: Int = 9999,
      @arg count: Int = 1000,
      choice: BackendChoice
  ): Unit = {
    ipStreams(choice).run(
      GearsStreamKeyValue.run(ipAddress(host, port, Protocol.IPv6), count)(using support = streamSupport)
    )
  }
  @main(
    name = "happy-eyeballs",
    doc = "Connects to whichever address of the hosts answers first, attempts staggered as RFC 8305 has them"
  )
  def happyEyeballs(
      @arg(doc = "a host to resolve, or an address; may be given several times") host: Seq[String],
      @arg port: Int = 9999,
      @arg(name = "delay-millis", doc = "how long an attempt has before the next is begun alongside it")
      delayMillis: Int = GearsHappyEyeballs.AttemptDelay.toMillis.toInt,
      choice: BackendChoice
  ): Unit = {
    ipStreams(choice).run(
      GearsHappyEyeballs.run(if host.isEmpty then Seq("localhost") else host, port, delayMillis.millis)(using
        support = streamSupport
      )
    )
  }
  @main
  def kvServe(@arg sock: String, choice: BackendChoice): Unit = {
    streams(choice).run(GearsKeyValue.serve(UnixAddress(sock)))
  }
  @main
  def kv(@arg sock: String, @arg count: Int = 1000, choice: BackendChoice): Unit = {
    streams(choice).run(GearsKeyValue.run(UnixAddress(sock), count))
  }
  @main(name = "kv4-serve")
  def kv4Serve(@arg host: String = "127.0.0.1", @arg port: Int = 9999, choice: BackendChoice): Unit = {
    ipStreams(choice).run(GearsKeyValue.serve(ipAddress(host, port, Protocol.IPv4)))
  }
  @main(name = "kv4")
  def kv4(
      @arg host: String = "127.0.0.1",
      @arg port: Int = 9999,
      @arg count: Int = 1000,
      choice: BackendChoice
  ): Unit = {
    ipStreams(choice).run(GearsKeyValue.run(ipAddress(host, port, Protocol.IPv4), count))
  }
  @main(
    name = "kv4-pooled",
    doc = "a client of kv4-serve whose commands each lease a connection from a pool, several at once"
  )
  def kv4Pooled(
      @arg host: String = "127.0.0.1",
      @arg port: Int = 9999,
      @arg count: Int = 1000,
      @arg(doc = "how many commands are under way at once, and so how many connections there are") parallel: Int = 8,
      choice: BackendChoice
  ): Unit = {
    ipStreams(choice).run(GearsPooledKeyValue.run(ipAddress(host, port, Protocol.IPv4), count, parallel))
  }
  @main(name = "kv6-serve")
  def kv6Serve(@arg host: String = "::1", @arg port: Int = 9999, choice: BackendChoice): Unit = {
    ipStreams(choice).run(GearsKeyValue.serve(ipAddress(host, port, Protocol.IPv6)))
  }
  @main(name = "kv6")
  def kv6(@arg host: String = "::1", @arg port: Int = 9999, @arg count: Int = 1000, choice: BackendChoice): Unit = {
    ipStreams(choice).run(GearsKeyValue.run(ipAddress(host, port, Protocol.IPv6), count))
  }
  @main
  def datagramServe(@arg sock: String, choice: BackendChoice): Unit = {
    backends
      .needing(choice.backend, "Unix datagram sockets") { case b: UnixDatagrams => b }
      .run(GearsDatagram.serve(UnixAddress(sock)))
  }
  @main
  def datagram(
      @arg sock: String,
      @arg localSock: String,
      @arg(short = 'm') message: String = "Hello from the gears datagram demo!",
      choice: BackendChoice
  ): Unit = {
    backends
      .needing(choice.backend, "Unix datagram sockets") { case b: UnixDatagrams => b }
      .run(GearsDatagram.run(sock, localSock, message))
  }
  @main(name = "stream-datagram-serve", doc = "datagram-serve with the streams: the packets a stream, sent back")
  def streamDatagramServe(@arg sock: String, choice: BackendChoice): Unit = {
    backends
      .needing(choice.backend, "Unix datagram sockets") { case b: UnixDatagrams => b }
      .run(gears.streams.demos.GearsStreamDatagram.serve(UnixAddress(sock))(using support = streamSupport))
  }
  @main(name = "stream-datagram", doc = "datagram with the streams: the client of stream-datagram-serve")
  def streamDatagram(
      @arg sock: String,
      @arg localSock: String,
      @arg(short = 'm') message: String = "Hello from the gears stream datagram demo!",
      choice: BackendChoice
  ): Unit = {
    backends
      .needing(choice.backend, "Unix datagram sockets") { case b: UnixDatagrams => b }
      .run(gears.streams.demos.GearsStreamDatagram.run(sock, localSock, message)(using support = streamSupport))
  }
  @main(name = "stream-datagram4-serve", doc = "datagram4-serve with the streams")
  def streamDatagram4Serve(@arg host: String = "127.0.0.1", @arg port: Int = 9999, choice: BackendChoice): Unit = {
    ipDatagrams(choice).run(
      gears.streams.demos.GearsStreamDatagram.serve(ipAddress(host, port, Protocol.IPv4))(using
        support = streamSupport
      )
    )
  }
  @main(name = "stream-datagram4", doc = "datagram4 with the streams: the client of stream-datagram4-serve")
  def streamDatagram4(
      @arg host: String = "127.0.0.1",
      @arg port: Int = 9999,
      @arg(short = 'm') message: String = "Hello from the gears stream datagram demo!",
      choice: BackendChoice
  ): Unit = {
    ipDatagrams(choice).run(
      gears.streams.demos.GearsStreamDatagram.run(ipAddress(host, port, Protocol.IPv4), message)(using
        support = streamSupport
      )
    )
  }
  @main(name = "stream-datagram6-serve", doc = "datagram6-serve with the streams")
  def streamDatagram6Serve(@arg host: String = "::1", @arg port: Int = 9999, choice: BackendChoice): Unit = {
    ipDatagrams(choice).run(
      gears.streams.demos.GearsStreamDatagram.serve(ipAddress(host, port, Protocol.IPv6))(using
        support = streamSupport
      )
    )
  }
  @main(name = "stream-datagram6", doc = "datagram6 with the streams: the client of stream-datagram6-serve")
  def streamDatagram6(
      @arg host: String = "::1",
      @arg port: Int = 9999,
      @arg(short = 'm') message: String = "Hello from the gears stream datagram demo!",
      choice: BackendChoice
  ): Unit = {
    ipDatagrams(choice).run(
      gears.streams.demos.GearsStreamDatagram.run(ipAddress(host, port, Protocol.IPv6), message)(using
        support = streamSupport
      )
    )
  }
  @main(name = "datagram4-serve")
  def datagram4Serve(@arg host: String = "127.0.0.1", @arg port: Int = 9999, choice: BackendChoice): Unit = {
    ipDatagrams(choice).run(GearsDatagram.serve(ipAddress(host, port, Protocol.IPv4)))
  }
  @main(name = "datagram4")
  def datagram4(
      @arg host: String = "127.0.0.1",
      @arg port: Int = 9999,
      @arg(short = 'm') message: String = "Hello from the gears datagram demo!",
      choice: BackendChoice
  ): Unit = {
    ipDatagrams(choice).run(GearsDatagram.run(ipAddress(host, port, Protocol.IPv4), message))
  }
  @main(name = "datagram6-serve")
  def datagram6Serve(@arg host: String = "::1", @arg port: Int = 9999, choice: BackendChoice): Unit = {
    ipDatagrams(choice).run(GearsDatagram.serve(ipAddress(host, port, Protocol.IPv6)))
  }
  @main(name = "datagram6")
  def datagram6(
      @arg host: String = "::1",
      @arg port: Int = 9999,
      @arg(short = 'm') message: String = "Hello from the gears datagram demo!",
      choice: BackendChoice
  ): Unit = {
    ipDatagrams(choice).run(GearsDatagram.run(ipAddress(host, port, Protocol.IPv6), message))
  }
  @main
  def whois(
      @arg host: String = "whois.iana.org",
      @arg port: Int = 43,
      @arg query: String = "example.com",
      choice: BackendChoice
  ): Unit = {
    backends
      .needing(choice.backend, "IP stream sockets and name resolution") { case b: (IpStreams & Resolving) => b }
      .run(GearsWhois.run(host, port, query))
  }
  @main(name = "stream-whois", doc = "whois with the streams: connected by name, the reply read as lines")
  def streamWhois(
      @arg host: String = "whois.iana.org",
      @arg port: Int = 43,
      @arg query: String = "example.com",
      choice: BackendChoice
  ): Unit = {
    ipStreams(choice).run(gears.streams.demos.GearsStreamWhois.run(host, port, query)(using support = streamSupport))
  }
  @main(name = "stream-timer", doc = "timer with the streams: a wait, and a clock ticking beside it")
  def streamTimer(
      @arg(name = "wait-millis") waitMillis: Int = 5000,
      @arg(name = "tick-millis") tickMillis: Int = 1000,
      choice: BackendChoice
  ): Unit = {
    backends
      .named(choice.backend)
      ._2
      .run(
        gears.streams.demos.GearsStreamTimer.run(waitMillis.millis, tickMillis.millis)(using support = streamSupport)
      )
  }
  @main(name = "stream-resolve", doc = "resolve with the streams: one lookup, its addresses the elements")
  def streamResolve(@arg host: String = "localhost", choice: BackendChoice): Unit = {
    backends
      .needing(choice.backend, "name resolution") { case b: Resolving => b }
      .run(gears.streams.demos.GearsStreamWhois.resolve(host)(using support = streamSupport))
  }
  @main(doc = "Cancelling ops: reads, blocking ops and timers, and the futures left running when the program ends")
  def cancel(choice: BackendChoice): Unit = {
    backends
      .needing(choice.backend, "blocking ops and pipes") { case b: (Blocking & Pipes) => b }
      .run(GearsCancel.run())
      .report()
  }
  @main
  def resolve(@arg host: String = "localhost", choice: BackendChoice): Unit = {
    backends.needing(choice.backend, "name resolution") { case b: Resolving => b }.run(GearsWhois.resolve(host))
  }

  private def ipDatagrams(choice: BackendChoice): DemoRunner[IpDatagrams & Resolving] =
    backends.needing(choice.backend, "IP datagram sockets and name resolution") { case b: (IpDatagrams & Resolving) =>
      b
    }

  private def ipStreams(choice: BackendChoice): DemoRunner[UnixStreams & IpStreams & Resolving] =
    backends.needing(choice.backend, "Unix and IP stream sockets and name resolution") {
      case b: (UnixStreams & IpStreams & Resolving) => b
    }

  /** What the streams ask of the application that runs them: somewhere to say things, and how the platform makes
    * buffers, here an arena's, freed when the server that took them is released.
    */
  private def streamSupport: StreamApp.IoSupport = new StreamApp.IoSupport {
    object console extends Console {
      def printLine(msg: String)(using Async): Unit = println(msg)
      def input: gears.async.streams.Stream[gears.async.streams.Bytes] = gears.async.streams.Stream.empty
      def charset: java.nio.charset.Charset = java.nio.charset.StandardCharsets.UTF_8
    }
    def buffers()(using Scope, Async): Int => ByteBuffer = {
      BufferArena.open().allocate
    }
  }

  /** Converts command-line host text at the boundary; socket operations take address values. */
  private def ipAddress(host: String, port: Int, protocol: Protocol)(using
      io: Io[Resolving],
      async: Async
  ): IpSocketAddress = {
    val address = SimpleIO.resolve(host).find(_.protocol == protocol).getOrElse {
      throw new java.io.IOException(s"No $protocol address for $host")
    }
    IpSocketAddress(address, port)
  }

  /** Runs the command `args` names. */
  def main(args: Array[String]): Unit = {
    ParserForMethods(this).runOrExit(args.toIndexedSeq)
  }
}
