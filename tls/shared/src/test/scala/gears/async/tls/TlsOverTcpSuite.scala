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
import gears.async.streams.Scope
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
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        Scope {
          val server = Tls.server(TlsFixtures.localhost.protocols("echo"))
          val serving = Future {
            listener
              .sessions { accepted =>
                Stream.scoped {
                  val secure = server.secure(accepted)
                  secure.reads.through(secure.writes) ++ Stream.evalSink(secure.endOfOutput())
                }
              }
              .take(names.length)
              .parJoin(names.length)
              .foreachDrop
          }
          val address = listener.address.asInstanceOf[IpSocketAddress]
          Scope {
            val client = Tls.client(TlsFixtures.trusting.protocols("echo"))
            for name <- names do
              // The last by the host's name alone, which is then the server's too.
              val connecting =
                if name == names.last then client.connect("localhost", address.port)
                else client.secure(tcp.connect(address), name)
              Scope {
                val secure = connecting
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
        Scope {
          val allocate = summon[StreamApp.IoSupport].buffers()
          Scope {
            val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
            Scope {
              val securing = Tls.server(TlsFixtures.localhost)
              // What is read is written back from the buffer it was lent in.
              def echo(connection: Connection)(using Async): Unit =
                while connection.readBuffer(connection.writeBuffer(_)) do ()
                connection.endOfOutput()
              val serving = Future {
                listener
                  .sessions { accepted =>
                    if secured then Stream.scoped(Stream.evalSink(echo(securing.secure(accepted))))
                    else Stream.evalSink(echo(accepted))
                  }
                  .take(1)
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
                val answer = echoed.await
                assert(java.util.Arrays.equals(answer, message))
              val address = listener.address.asInstanceOf[IpSocketAddress]
              Scope {
                val client = Tls.client(TlsFixtures.trusting)
                Scope {
                  val connection = tcp.connect(address)
                  if secured then Scope(exchange(client.secure(connection, "localhost"))) else exchange(connection)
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
        Scope {
          val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
          Scope {
            val securing = Tls.server(TlsFixtures.localhost)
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
              listener
                .sessions { accepted =>
                  if secured then Stream.scoped(Stream.evalSink(serve(securing.secure(accepted))))
                  else Stream.evalSink(serve(accepted))
                }
                .take(1)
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
            Scope {
              val client = Tls.client(TlsFixtures.trusting)
              Scope {
                val connection = tcp.connect(address)
                if secured then Scope(ask(client.secure(connection, "localhost"))) else ask(connection)
              }
            }
            serving.await
          }
        }
    }

  test("a secured connection whose peer takes nothing is let go of, with a write to it still under way") {
    Io.run(using backend):
      val io = summon[Io[backend.Interface]]
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val server = Tls.server(TlsFixtures.localhost)
        val client = Tls.client(TlsFixtures.trusting)
        val taking = Future.Promise[Unit]()
        val peer = Future(scala.util.Try(Scope {
          val connection = server.secure(listener.accept())
          taking.asFuture.await
          all(connection).length
        }))
        val message = new Array[Byte](12 << 20)
        var writing: Future[Unit] | Null = null
        val holding = Future(Scope {
          val connection = client.secure(tcp.connect(listener.address.asInstanceOf[IpSocketAddress]), "localhost")
          writing = Future(connection.write(ByteChunk.wrap(message)))
          io.sleep(300)
        })
        val until = System.nanoTime() + 7_000_000_000L
        while holding.poll().isEmpty && System.nanoTime() < until do io.sleep(20)
        val ended = holding.poll()
        taking.complete(scala.util.Success(())) // or nothing here would end, where it is not let go of
        assertEquals(ended, Some(scala.util.Success(())), "the end of the scope, its peer taking nothing")
        val written = writing.nn.awaitResult
        assert(written.failed.toOption.exists(_.isInstanceOf[java.io.IOException]), written.toString)
        val heard = peer.await
        assert(heard.isFailure, s"what was cut short was read as whole: $heard")
      }
  }
