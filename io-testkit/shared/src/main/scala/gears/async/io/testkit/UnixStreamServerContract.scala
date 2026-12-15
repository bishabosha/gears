package gears.async.io
package testkit

import gears.async.Async
import gears.async.Future
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection
import gears.async.streams.net.unix
import gears.streams.demos.StreamFrames

import java.io.IOException
import java.nio.ByteBuffer
import scala.util.Failure
import scala.util.Success

/** The streams' server and client over Unix domain stream sockets (`gears.async.streams.net.unix`): what differs from
  * TCP, which `StreamServerContract` checks the rest of, is how they are bound and connected, and the socket's file.
  */
trait UnixStreamServerContract extends FileSystemFixture {
  val backend: Backend { type Interface <: UnixStreams }

  private given StreamApp.IoSupport:
    object console extends Console:
      def printLine(msg: String)(using Async): Unit = ()
      def input: gears.async.streams.Stream[gears.async.streams.Chunk[Byte]] = gears.async.streams.Stream.empty
      def charset: java.nio.charset.Charset = java.nio.charset.StandardCharsets.UTF_8
    def buffers()(using Scope, Async): Int => ByteBuffer =
      Scope.bracket(BufferArena.open())(_.close()).allocate

  /** Replies to each frame with the same frame, until the client ends. */
  private def echo(client: Connection): Stream[Nothing] =
    client.reads.through(StreamFrames.decode()).through(StreamFrames.encode).through(client.writes)

  /** Runs an echo server at `address` for `body`, which is run once it listens, and stops it after. */
  private def serving[T](io: Io[backend.Interface], address: UnixAddress)(body: => T)(using Async.Spawn): T = {
    val bound = Future.Promise[Unit]()
    val server = Future {
      try
        Scope {
          val server = unix.bind(address)(using io)
          assertEquals(server.address, address)
          bound.complete(Success(()))
          server.sessions(echo).parJoin(server.connections).foreachDrop
        }
      catch
        case e: Throwable =>
          bound.complete(Failure(e)) // if it never bound; ignored if it had
          throw e
    }
    try {
      bound.asFuture.await
      body
    } finally {
      server.cancel()
      server.awaitResult
    }
  }

  /** What an echo of `messages` over one connection of `connecting` gives. */
  private def exchange(connecting: (Scope, Async) ?=> Connection, messages: String*)(using Async): List[String] =
    Scope {
      val server = connecting
      val requests = Stream(messages*).through(StreamFrames.encode).through(server.writes)
      server.reads.through(StreamFrames.decode()).take(messages.size).concurrently(requests).runToList
    }

  test("a server at a socket file is talked to by a client connected to the file") {
    withTempDir { dir =>
      running { io ?=>
        val address = UnixAddress(dir.resolve("stream.sock").toString)
        serving(io, address) {
          assertEquals(exchange(unix.connect(address)(using io), "one", "", "x" * 20000), List("one", "", "x" * 20000))
          // A client of several connections, at once and one after another.
          Scope {
            val client = unix.client(connections = 2)(using io)
            val both = List("left", "right").map(m => Future(exchange(client.connect(address), m)))
            assertEquals(both.map(_.await), List(List("left"), List("right")))
            for i <- 1 to 3 do assertEquals(exchange(client.connect(address), s"again $i"), List(s"again $i"))
          }
        }
      }
    }
  }

  test("a server's socket file is there while it listens, and removed when it is released") {
    withTempDir { dir =>
      running { io ?=>
        val path = dir.resolve("gone.sock")
        val address = UnixAddress(path.toString)
        serving(io, address) {
          assert(HostFiles.exists(path), "no socket file while listening")
          assertEquals(exchange(unix.connect(address)(using io), "hello"), List("hello"))
        }
        assert(!HostFiles.exists(path), "the socket file outlived its server")
        // Nothing is there to connect to, and the path is free for a server to listen on again.
        val refused = intercept[IOException](Scope { unix.connect(address)(using io); () })
        assert(refused != null)
        serving(io, address) {
          assertEquals(exchange(unix.connect(address)(using io), "again"), List("again"))
        }
      }
    }
  }
}
