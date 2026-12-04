package gears.async.io
package testkit

import gears.async.Async
import gears.async.Future
import gears.async.streams.Chunk
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.Text
import gears.async.streams.net.unix
import gears.async.withTimeout

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import scala.concurrent.duration.*
import scala.util.Failure
import scala.util.Success

/** The streams' Unix domain datagram sockets (`gears.async.streams.net.unix`): what differs from UDP, which
  * `StreamDatagramContract` checks the rest of, is how they are bound and connected, and the sockets' files.
  */
trait StreamUnixDatagramContract extends FileSystemFixture {
  val backend: Backend { type Interface <: UnixDatagrams }

  private val Limit = 5.seconds

  private given StreamApp.IoSupport:
    object console extends Console:
      def printLine(msg: String)(using Async): Unit = ()
    def buffers: Resource[Int => ByteBuffer] = Resource:
      val arena = BufferArena.open()
      Resource.onRelease(arena.close())
      arena.allocate

  private def packet(text: String): Chunk[Byte] = Text.encode(text, StandardCharsets.UTF_8)
  private def message(bytes: Chunk[Byte]): String = Text.decode(bytes, StandardCharsets.UTF_8)

  test("a socket bound to a path echoes to the clients bound to theirs, and the files go with the sockets") {
    withTempDir { dir =>
      running { io ?=>
        val address = UnixAddress(dir.resolve("server.sock").toString)
        val bound = Future.Promise[Unit]()
        val server = Future {
          try
            Stream
              .resource(unix.bindDatagram(address)(using io))
              .flatMap { socket =>
                assertEquals(socket.address, address)
                bound.complete(Success(()))
                socket.receives.through(socket.sends)
              }
              .foreachDrop
          catch
            case e: Throwable =>
              bound.complete(Failure(e))
              throw e
        }
        try {
          bound.asFuture.await
          // One of its own, and two of a client's that has buffers for one at a time.
          val own = UnixAddress(dir.resolve("own.sock").toString)
          val reply = unix.connectDatagram(address, own)(using io).use { socket =>
            assertEquals(socket.peer, address)
            assertEquals(socket.address, own)
            withTimeout(Limit) {
              socket.send(packet("one of its own"))
              message(socket.receive())
            }(using io)
          }
          assertEquals(reply, "one of its own")
          assert(!HostFiles.exists(own.path), "the client's socket file outlived its socket")
          unix.datagramClient(sockets = 1, maxPacketSize = 256)(using io).use { client =>
            for i <- 1 to 3 do
              val local = UnixAddress(dir.resolve(s"client$i.sock").toString)
              val replies = Stream
                .resource(client.connect(address, local))
                .flatMap { socket =>
                  val sending = Stream(packet(s"a$i"), packet(s"b$i")).through(socket.sends)
                  socket.receives.take(2).map(message).concurrently(sending)
                }
                .timeout(Limit)(using io)
                .runToList
              assertEquals(replies, List(s"a$i", s"b$i"))
          }
        } finally {
          server.cancel()
          server.awaitResult
        }
        assert(!HostFiles.exists(address.path), "the server's socket file outlived its socket")
      }
    }
  }
}
