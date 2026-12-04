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
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp

import java.nio.ByteBuffer

/** TLS over the streams' TCP connections, on the loopback, over `backend`: a server whose connections are secured as
  * they are accepted, and clients of it.
  */
abstract class TlsOverTcpSuite(backend: Backend { type Interface <: IpStreams }) extends munit.FunSuite:

  private given StreamApp.IoSupport:
    object console extends Console:
      def printLine(msg: String)(using Async): Unit = ()
    def buffers: Resource[Int => ByteBuffer] = Resource:
      val arena = BufferArena.open()
      Resource.onRelease(arena.close())
      arena.allocate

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
