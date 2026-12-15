package gears.async.io
package testkit

import gears.async.Async
import gears.async.Future
import gears.async.streams.Chunk
import gears.async.streams.Scope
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
      def input: gears.async.streams.Stream[gears.async.streams.Chunk[Byte]] = gears.async.streams.Stream.empty
      def charset: java.nio.charset.Charset = java.nio.charset.StandardCharsets.UTF_8
    def buffers()(using Scope, Async): Int => ByteBuffer =
      Scope.bracket(BufferArena.open())(_.close()).allocate

  private def packet(text: String): Chunk[Byte] = Text.encode(text, StandardCharsets.UTF_8)
  private def message(bytes: Chunk[Byte]): String = Text.decode(bytes, StandardCharsets.UTF_8)

  test("a socket bound to a path echoes to the clients bound to theirs, and the files go with the sockets") {
    withTempDir { dir =>
      running { io ?=>
        val address = UnixAddress(dir.resolve("server.sock").toString)
        val bound = Future.Promise[Unit]()
        val server = Future {
          try
            Scope {
              val socket = unix.bindDatagram(address)(using io)
              assertEquals(socket.address, address)
              bound.complete(Success(()))
              socket.receives.through(socket.sends).foreachDrop
            }
          catch
            case e: Throwable =>
              bound.complete(Failure(e))
              throw e
        }
        try {
          bound.asFuture.await
          // One of its own, and two of a client's that has buffers for one at a time.
          val own = UnixAddress(dir.resolve("own.sock").toString)
          val reply = Scope {
            val socket = unix.connectDatagram(address, own)(using io)
            assertEquals(socket.peer, address)
            assertEquals(socket.address, own)
            withTimeout(Limit) {
              socket.send(packet("one of its own"))
              message(socket.receive())
            }(using io)
          }
          assertEquals(reply, "one of its own")
          assert(!HostFiles.exists(own.path), "the client's socket file outlived its socket")
          Scope {
            val client = unix.datagramClient(sockets = 1, maxPacketSize = 256)(using io)
            for i <- 1 to 3 do
              val local = UnixAddress(dir.resolve(s"client$i.sock").toString)
              val replies = Scope {
                val socket = client.connect(address, local)
                val sending = Stream(packet(s"a$i"), packet(s"b$i")).through(socket.sends)
                socket.receives.take(2).map(message).concurrently(sending).timeout(Limit)(using io).runToList
              }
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
