package gears.async.io
package node

import gears.async.Async
import gears.async.Future
import gears.async.io.testkit.BufferArena
import gears.async.streams.ByteChunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.tcp

import java.nio.ByteBuffer
import scala.scalajs.js

/** What a peer sent before it closed is read, however late: Node closes a socket of itself once both ends have ended,
  * and may by then have handed over chunks that no read has taken.
  */
class NodeLateReadSuite extends munit.FunSuite {
  override def test(options: munit.TestOptions)(body: => Any)(using loc: munit.Location): Unit =
    super.test(options) {
      js.async {
        val result: Any = body
        result
      }.toFuture
    }

  private given StreamApp.IoSupport with {
    object console extends Console {
      def printLine(msg: String)(using Async): Unit = ()
      def input: gears.async.streams.Stream[gears.async.streams.Chunk[Byte]] = gears.async.streams.Stream.empty
      def charset: java.nio.charset.Charset = java.nio.charset.StandardCharsets.UTF_8
    }
    def buffers()(using Scope, Async): Int => ByteBuffer =
      Scope.bracket(BufferArena.open())(_.close()).allocate
  }

  // Node hands a socket's bytes over in chunks of up to 64 KiB, and the end with the last of them: a size whose last
  // chunk is more than a read takes leaves some of it held as the socket closes.
  for size <- List(40_000, 100_000, 433_216) do
    test(s"what a peer sent before both ends had ended is all read, though Node closed the socket meanwhile: $size") {
      Io.run(using NodeBackend) { io ?=>
        Scope {
          val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
          val serving = Future {
            listener
              .sessions { accepted =>
                Stream.evalSink {
                  accepted.write(ByteChunk.wrap(Array.tabulate[Byte](size)(_.toByte)))
                  accepted.endOfOutput()
                }
              }
              .take(1)
              .parJoin(1)
              .foreachDrop
          }
          Scope {
            val connection = tcp.connect(listener.address.asInstanceOf[IpSocketAddress])
            connection.endOfOutput() // so that the peer's end is the second, and Node closes the socket at it
            var read = 0L
            var chunk = connection.readOrNull()
            while chunk != null do {
              read += chunk.size
              io.perform(io.ops.timer(1)) // a reader that does something between its reads, for a turn of Node's
              chunk = connection.readOrNull()
            }
            assertEquals(read, size.toLong)
          }
          serving.await
        }
      }
    }
}
