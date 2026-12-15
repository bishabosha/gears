package gears.async.tls.interop

import gears.async.Async
import gears.async.Future
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.streams.ByteChunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp
import gears.async.tls.Tls
import gears.async.tls.TlsFixtures
import gears.async.tls.TlsTestSupport

import language.experimental.captureChecking

/** One end of a TLS connection, as a program: what the platforms' TLS are checked against each other with, each run as
  * a process of its own (see `InteropSuite`).
  *
  *   - `server` listens on a port of the loopback's that the system picks, prints `PORT` and the port, secures the one
  *     connection it accepts as `localhost`, and echoes what it reads until the client ends its output, when it ends
  *     its own.
  *   - `client <port>` connects there, secures the connection to `localhost`, writes `Size` bytes while it reads them
  *     back, ends its output and reads to the server's end, and prints `OK`, with the version of TLS and the cipher, if
  *     what came back is what it wrote.
  *
  * With `certified` after those, the server requires a certificate of its client, and the client has one.
  *
  * Either fails, and its process with it, if anything is not as that says.
  */
object Interop extends TlsTestSupport:

  /** More than a record, than a socket's buffer, and than what either end holds at once. */
  inline val Size = 300_000

  private val Protocols = Seq("interop")

  private def say(line: String): Unit =
    System.out.println(line)
    System.out.flush()

  def run(args: Seq[String])(using Io[IpStreams], Async.Spawn): Unit = args match
    case Seq("server")                    => server(certified = false)
    case Seq("server", "certified")       => server(certified = true)
    case Seq("client", port)              => client(port.toInt, certified = false)
    case Seq("client", port, "certified") => client(port.toInt, certified = true)
    case _                                =>
      throw new IllegalArgumentException(s"server, or client <port>, and certified or not: ${args.mkString(" ")}")

  private def server(certified: Boolean)(using Io[IpStreams], Async.Spawn): Unit =
    Scope {
      val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
      val context =
        if certified then TlsFixtures.serverTrustingClients.requiringClientCertificate else TlsFixtures.localhost
      Scope {
        val server = Tls.server(context.protocols(Protocols*))
        say(s"PORT ${listener.address.asInstanceOf[IpSocketAddress].port}")
        listener
          .sessions { accepted =>
            Stream.scoped {
              val secure = server.secure(accepted)
              secure.reads.through(secure.writes) ++ Stream.evalSink(secure.endOfOutput())
            }
          }
          .take(1)
          .parJoin(1)
          .foreachDrop
      }
    }

  private def all(connection: Connection^)(using Async^): Array[Byte] =
    val out = new java.io.ByteArrayOutputStream
    var chunk = connection.readOrNull()
    while chunk != null do
      out.write(chunk.toArray)
      chunk = connection.readOrNull()
    out.toByteArray

  private def client(port: Int, certified: Boolean)(using Io[IpStreams], Async.Spawn): Unit =
    val message = Array.tabulate[Byte](Size)(i => (i * 29 + i / 513).toByte)
    val context = if certified then TlsFixtures.clientWithCertificate else TlsFixtures.trusting
    Scope {
      val client = Tls.client(context.protocols(Protocols*))
      Scope {
        val connection = tcp.connect(IpSocketAddress(IpAddress.IPv4Loopback, port))
        Scope {
          val secure = client.secure(connection, "localhost")
          if !secure.protocol.contains("interop") then
            throw new IllegalStateException(s"The protocol agreed on is ${secure.protocol}")
          val echoed = Future(all(secure))
          // In pieces of a size that is no record's, nor a multiple of one.
          var at = 0
          while at < message.length do
            val count = math.min(10_007, message.length - at)
            secure.write(ByteChunk.wrap(java.util.Arrays.copyOfRange(message, at, at + count)))
            at += count
          secure.endOfOutput()
          val back = echoed.await
          if !java.util.Arrays.equals(back, message) then
            throw new IllegalStateException(s"${back.length} bytes came back, and not the ${message.length} written")
          say(s"OK ${secure.version} ${secure.cipher}")
        }
      }
    }
