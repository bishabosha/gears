package gears.async.tls

import gears.async.Async
import gears.async.Future
import gears.async.io.Backend
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.testkit.BufferArena
import gears.async.streams.ByteChunk
import gears.async.streams.ByteReader
import gears.async.streams.ByteWriter
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp

import java.nio.ByteBuffer

/** TLS over the streams' TCP connections, on the loopback, over `backend`: a server whose connections are secured as
  * they are accepted, and clients of it.
  */
abstract class TlsOverTcpSuite(backend: Backend { type Interface <: IpStreams })
    extends munit.FunSuite
    with TlsTestSupport:

  private def all(connection: Connection)(using Async): Array[Byte] =
    val out = new java.io.ByteArrayOutputStream
    var chunk = connection.readOrNull()
    while chunk != null do
      out.write(chunk.toArray)
      chunk = connection.readOrNull()
    out.toByteArray

  test("a server secures the connections it accepts, and echoes what its clients send, by name and by address") {
    Io.run(using backend):
      val message = Array.tabulate[Byte](500_000)(i => (i * 17 + i / 4096).toByte)
      val names = List("localhost", "127.0.0.1") // the certificate is of both
      tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0)).use { listener =>
        Tls.server(TlsFixtures.localhost, protocols = Seq("echo")).use { securing =>
          val serving = Future {
            listener.accepts
              .take(names.length)
              .map { accepted =>
                Stream.resource(securing.secure(accepted)).flatMap { secure =>
                  secure.reads.through(secure.writes) ++ Stream.evalSink(secure.endOfOutput())
                }
              }
              .parJoin(names.length)
              .foreachDrop
          }
          val address = listener.address.asInstanceOf[IpSocketAddress]
          Tls.client(TlsFixtures.trusting, protocols = Seq("echo")).use { client =>
            for name <- names do
              tcp.connect(address).use { connection =>
                client.secure(connection, name).use { secure =>
                  assertEquals(secure.protocol, Some("echo"))
                  // The echo comes back as it is sent: read beside the write, or both ends would wait on full buffers.
                  val echoed = Future(all(secure))
                  secure.write(ByteChunk.wrap(message))
                  secure.endOfOutput()
                  assert(java.util.Arrays.equals(echoed.await, message), name)
                }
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
                    if secured then Stream.resource(securing.secure(accepted)).flatMap(s => Stream.evalSink(echo(s)))
                    else Stream.evalSink(echo(accepted))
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
    test(s"requests of HTTP/1's shape are answered over one connection, read and written as a protocol is${
        if secured then ", over TLS" else ""
      }") {
      Io.run(using backend):
        tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0)).use { listener =>
          Tls.server(TlsFixtures.localhost).use { securing =>
            // Each request is a line, a length, and a body of that length, which is sent back.
            def serve(connection: Connection)(using Async): Unit =
              val reader = ByteReader(connection)
              val writer = ByteWriter(connection)
              var line = reader.readLine()
              while line != null do
                val length = reader.readLine().nn.stripPrefix("Content-Length: ").toInt
                assertEquals(reader.readLine(), "")
                writer.writeLatin1(s"HTTP/1.1 200 OK\r\nContent-Length: $length\r\nX-Asked: $line\r\n\r\n")
                val body = reader.take(length)
                var chunk = body.readOrNull()
                while chunk != null do
                  writer.write(chunk)
                  chunk = body.readOrNull()
                writer.flush()
                line = reader.readLine()
              connection.endOfOutput()
            val serving = Future {
              listener.accepts
                .take(1)
                .map { accepted =>
                  if secured then Stream.resource(securing.secure(accepted)).flatMap(s => Stream.evalSink(serve(s)))
                  else Stream.evalSink(serve(accepted))
                }
                .parJoin(1)
                .foreachDrop
            }
            def ask(connection: Connection)(using Async.Spawn): Unit =
              val reader = ByteReader(connection)
              val writer = ByteWriter(connection)
              for (size, index) <- List(0, 10, 100_000, 3).zipWithIndex do
                val body = Array.tabulate[Byte](size)(i => (i * 17 + index).toByte)
                writer.writeLatin1(s"POST /$index HTTP/1.1\r\nContent-Length: $size\r\n\r\n")
                writer.flush()
                // A large body is read back beside its writing, or both ends would wait on full buffers.
                val answered = Future {
                  assertEquals(reader.readLine(), "HTTP/1.1 200 OK")
                  assertEquals(reader.readLine(), s"Content-Length: $size")
                  assertEquals(reader.readLine(), s"X-Asked: POST /$index HTTP/1.1")
                  assertEquals(reader.readLine(), "")
                  reader.readExactly(size).toArray
                }
                writer.write(body)
                writer.flush()
                assert(java.util.Arrays.equals(answered.await, body), s"request $index")
              connection.endOfOutput()
              assert(reader.ended())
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
