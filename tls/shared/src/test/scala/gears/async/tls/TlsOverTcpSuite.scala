package gears.async.tls

import gears.async.Async
import gears.async.Future
import gears.async.io.Backend
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.Resolving
import gears.async.io.testkit.BufferArena
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp

import java.nio.ByteBuffer

/** TLS over the streams' TCP connections, on the loopback, over `backend`: a server whose connections are secured as
  * they are accepted, and clients of it.
  */
abstract class TlsOverTcpSuite(backend: Backend { type Interface <: IpStreams & Resolving })
    extends munit.FunSuite
    with TlsTestSupport:

  private def all(connection: Connection)(using Async): Array[Byte] =
    val out = new java.io.ByteArrayOutputStream
    var chunk = connection.readOrNull()
    while chunk != null do
      out.write(chunk.toArray)
      chunk = connection.readOrNull()
    out.toByteArray

  /** What a test needs to read lines and counted bodies from `connection`: it keeps what it read beyond them. */
  private final class Reading(connection: Connection):
    private var kept = new Array[Byte](0)

    /** Reads more, and answers whether there was more. */
    private def more()(using Async): Boolean =
      val chunk = connection.readOrNull()
      if chunk == null then false
      else
        kept = kept ++ chunk.toArray
        true

    /** The next line without its CRLF, or null at the end. */
    def line()(using Async): String | Null =
      var end = kept.indexOf('\n'.toByte)
      while end < 0 && more() do end = kept.indexOf('\n'.toByte)
      if end < 0 then
        assertEquals(kept.length, 0, "the connection ended within a line")
        null
      else
        val line = new String(kept, 0, end - 1, java.nio.charset.StandardCharsets.ISO_8859_1)
        kept = kept.drop(end + 1)
        line

    /** The next `count` bytes. */
    def bytes(count: Int)(using Async): Array[Byte] =
      val out = new java.io.ByteArrayOutputStream(count)
      while out.size() < count do
        if kept.isEmpty then
          val continued = more()
          assert(continued, "the connection ended within a body")
        val taken = math.min(count - out.size(), kept.length)
        out.write(kept, 0, taken)
        kept = kept.drop(taken)
      out.toByteArray

    def ended()(using Async): Boolean = kept.isEmpty && !more()

  private def latin1(text: String): Chunk[Byte] =
    ByteChunk.wrap(text.getBytes(java.nio.charset.StandardCharsets.ISO_8859_1))

  test("a server secures the connections it accepts, and echoes what its clients send, by name and by address") {
    Io.run(using backend):
      val message = Array.tabulate[Byte](500_000)(i => (i * 17 + i / 4096).toByte)
      val names = List("localhost", "127.0.0.1", "connected by name") // the certificate is of the first two
      tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0)).use { listener =>
        Tls.server(TlsFixtures.localhost.protocols("echo")).use { server =>
          val serving = Future {
            listener.accepts
              .take(names.length)
              .map { accepted =>
                server.secure(accepted).stream { secure =>
                  secure.reads.through(secure.writes) ++ Stream.evalSink(secure.endOfOutput())
                }
              }
              .parJoin(names.length)
              .foreachDrop
          }
          val address = listener.address.asInstanceOf[IpSocketAddress]
          Tls.client(TlsFixtures.trusting.protocols("echo")).use { client =>
            for name <- names do
              // The last by the host's name alone, which is then the server's too.
              val connecting =
                if name == names.last then client.connect("localhost", address.port)
                else client.secure(tcp.connect(address), name)
              connecting.use { secure =>
                assertEquals(secure.protocol, Some("echo"))
                // The echo comes back as it is sent: read beside the write, or both ends would wait on full buffers.
                val echoed = Future(all(secure))
                secure.write(ByteChunk.wrap(message))
                secure.endOfOutput()
                val answer = echoed.await
                assert(java.util.Arrays.equals(answer, message), name)
              }
          }
          serving.await
        }
      }
  }

  test("an accepted connection is secured once: acquired again, while the first is open or after it, it fails") {
    Io.run(using backend):
      val message = Array.tabulate[Byte](50_000)(i => (i * 7 + i / 512).toByte)
      tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0)).use { listener =>
        Tls.server(TlsFixtures.localhost).use { server =>
          val serving = Future {
            listener.accepts
              .take(1)
              .foreach { accepted =>
                val securing = server.secure(accepted) // made as often as wanted: it is acquiring it that takes
                val again = server.secure(accepted)
                securing.use { secure =>
                  val whileOpen = intercept[IllegalStateException](again.use(_ => ()))
                  assert(whileOpen.getMessage.nn.startsWith("Used already"), whileOpen)
                  // The first is as it was: it is still what the client is talking to.
                  secure.reads.through(secure.writes).foreachDrop
                  secure.endOfOutput()
                }
                val after = intercept[IllegalStateException](securing.use(_ => ()))
                assert(after.getMessage.nn.startsWith("Used already"), after)
                val asStream = intercept[IllegalStateException](again.stream(_ => Stream[Int]()).foreachDrop)
                assert(asStream.getMessage.nn.startsWith("Used already"), asStream)
              }
          }
          val address = listener.address.asInstanceOf[IpSocketAddress]
          Tls.client(TlsFixtures.trusting).use { client =>
            client.secure(tcp.connect(address), "localhost").use { secure =>
              val echoed = Future(all(secure))
              secure.write(ByteChunk.wrap(message))
              secure.endOfOutput()
              val answer = echoed.await
              assert(java.util.Arrays.equals(answer, message))
            }
          }
          serving.await
        }
      }
  }

  test("an accepted connection that outlasts its listener unsecured is closed with it, and securing it then fails") {
    Io.run(using backend):
      Tls.server(TlsFixtures.localhost).use { server =>
        var kept: Resource[SecureConnection] | Null = null
        var seen: Future[Array[Byte]] | Null = null
        tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0)).use { listener =>
          val address = listener.address.asInstanceOf[IpSocketAddress]
          // A client that says nothing, and reads until the server is done with it.
          seen = Future(tcp.connect(address).use(all(_)))
          listener.accepts.take(1).foreach(accepted => kept = server.secure(accepted))
        }
        // The listener closed what nobody took: the client sees the end, with nothing of a handshake before it.
        val read = seen.nn.await
        assertEquals(read.length, 0)
        val late = intercept[IllegalStateException](kept.nn.use(_ => ()))
        assert(late.getMessage.nn.contains("closed with the block it was made in"), late)
      }
  }

  /** Everything a connection gives until its end, read as it lends it. */
  private def allLent(connection: Connection)(using Async): Array[Byte] =
    val out = new java.io.ByteArrayOutputStream
    val keeping: ByteBuffer => Unit = lent =>
      val bytes = new Array[Byte](lent.remaining)
      lent.get(bytes)
      out.write(bytes)
    while connection.readBuffer(keeping) do ()
    out.toByteArray

  for secured <- List(false, true) do
    test(s"bytes written from buffers and read as they are lent are what was written${
        if secured then ", over TLS" else ""
      }") {
      Io.run(using backend):
        val message = Array.tabulate[Byte](500_000)(i => (i * 13 + i / 777).toByte)
        summon[StreamApp.IoSupport].buffers.use { allocate =>
          tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0)).use { listener =>
            Tls.server(TlsFixtures.localhost).use { securing =>
              // What is read is written back from the buffer it was lent in.
              def echo(connection: Connection)(using Async): Unit =
                while connection.readBuffer(connection.writeBuffer(_)) do ()
                connection.endOfOutput()
              val serving = Future {
                listener.accepts
                  .take(1)
                  .map { accepted =>
                    if secured then securing.secure(accepted).stream(s => Stream.evalSink(echo(s)))
                    else accepted.stream(c => Stream.evalSink(echo(c)))
                  }
                  .parJoin(1)
                  .foreachDrop
              }
              def exchange(connection: Connection)(using Async.Spawn): Unit =
                val echoed = Future(allLent(connection))
                val src = allocate(60_000) // more than a record, and than a connection's own buffer
                var at = 0
                while at < message.length do
                  val count = math.min(src.capacity, message.length - at)
                  src.clear()
                  src.put(message, at, count)
                  src.flip()
                  connection.writeBuffer(src)
                  assertEquals(src.remaining, 0)
                  at += count
                connection.endOfOutput()
                assert(java.util.Arrays.equals(echoed.await, message))
              val address = listener.address.asInstanceOf[IpSocketAddress]
              Tls.client(TlsFixtures.trusting).use { client =>
                tcp.connect(address).use { connection =>
                  if secured then client.secure(connection, "localhost").use(exchange(_)) else exchange(connection)
                }
              }
              serving.await
            }
          }
        }
    }

  for secured <- List(false, true) do
    test(s"requests of HTTP/1's shape are answered over one connection, read by line and by length${
        if secured then ", over TLS" else ""
      }") {
      Io.run(using backend):
        tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0)).use { listener =>
          Tls.server(TlsFixtures.localhost).use { securing =>
            // Each request is a line, a length, and a body of that length, which is sent back.
            def serve(connection: Connection)(using Async): Unit =
              val reading = Reading(connection)
              var line = reading.line()
              while line != null do
                val length = reading.line().nn.stripPrefix("Content-Length: ").toInt
                assertEquals(reading.line(), "")
                connection.write(latin1(s"HTTP/1.1 200 OK\r\nContent-Length: $length\r\nX-Asked: $line\r\n\r\n"))
                connection.write(ByteChunk.wrap(reading.bytes(length)))
                line = reading.line()
              connection.endOfOutput()
            val serving = Future {
              listener.accepts
                .take(1)
                .map { accepted =>
                  if secured then securing.secure(accepted).stream(s => Stream.evalSink(serve(s)))
                  else accepted.stream(c => Stream.evalSink(serve(c)))
                }
                .parJoin(1)
                .foreachDrop
            }
            def ask(connection: Connection)(using Async.Spawn): Unit =
              val reading = Reading(connection)
              for (size, index) <- List(0, 10, 100_000, 3).zipWithIndex do
                val body = Array.tabulate[Byte](size)(i => (i * 17 + index).toByte)
                connection.write(latin1(s"POST /$index HTTP/1.1\r\nContent-Length: $size\r\n\r\n"))
                // A large body is read back beside its writing, or both ends would wait on full buffers.
                val answered = Future {
                  assertEquals(reading.line(), "HTTP/1.1 200 OK")
                  assertEquals(reading.line(), s"Content-Length: $size")
                  assertEquals(reading.line(), s"X-Asked: POST /$index HTTP/1.1")
                  assertEquals(reading.line(), "")
                  reading.bytes(size)
                }
                connection.write(ByteChunk.wrap(body))
                val answer = answered.await
                assert(java.util.Arrays.equals(answer, body), s"request $index")
              connection.endOfOutput()
              val ended = reading.ended()
              assert(ended)
            val address = listener.address.asInstanceOf[IpSocketAddress]
            Tls.client(TlsFixtures.trusting).use { client =>
              tcp.connect(address).use { connection =>
                if secured then client.secure(connection, "localhost").use(ask(_)) else ask(connection)
              }
            }
            serving.await
          }
        }
    }
