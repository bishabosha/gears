package gears.async.io
package testkit

import gears.async.Async
import gears.async.Future
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.Text
import gears.async.streams.files.fifo
import gears.async.withTimeout

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import scala.concurrent.duration.*

/** The streams' FIFO ends (`gears.async.streams.files.fifo`) over a backend with FIFOs. */
trait StreamFifoContract extends FileSystemFixture {
  val backend: Backend { type Interface <: Fifos }

  /** How long a reader waits for what a writer should send. */
  private val Limit = 5.seconds

  private given StreamApp.IoSupport:
    object console extends Console:
      def printLine(msg: String)(using Async): Unit = ()
      def input: gears.async.streams.Stream[gears.async.streams.Chunk[Byte]] = gears.async.streams.Stream.empty
      def charset: java.nio.charset.Charset = java.nio.charset.StandardCharsets.UTF_8
    def buffers()(using Scope, Async): Int => ByteBuffer =
      Scope.bracket(BufferArena.open())(_.close()).allocate

  private def encoded(text: String): Chunk[Byte] = Text.encode(text, StandardCharsets.UTF_8)
  private def decoded(chunks: List[Chunk[Byte]]): String =
    Text.decode(chunks.foldLeft(Chunk.empty[Byte])(_ ++ _), StandardCharsets.UTF_8)

  test("a FIFO's read end is a stream of what a writer's stream sends, which ends when the writer is released") {
    withTempDir { dir =>
      running { io ?=>
        val path = dir.resolve("fifo")
        mkfifo(path)
        Scope {
          val source = fifo.reader(path.toString, bufferSize = 64)(using io)
          // With no writer it is at its end, each time it is asked.
          assertEquals(source.reads.runToList, Nil)
          assertEquals(source.read(), None)
          def send(parts: String*)(using Async): Unit =
            Scope:
              val sink = fifo.writer(path.toString, bufferSize = 16)(using io)
              Stream(parts.map(encoded)*).through(sink.writes).foreachDrop
          def hear()(using Async): String = withTimeout(Limit) {
            var heard = List.empty[Chunk[Byte]]
            // Nothing says a writer has come: looked for until one has, then read to its end.
            while heard.isEmpty do
              heard = source.reads.runToList
              if heard.isEmpty then settle(io)
            decoded(heard)
          }(using io)
          // More than the writer's buffer, and more than the reader's.
          val first = Future(send("one, ", "x" * 200, ", three"))
          assertEquals(hear(), "one, " + "x" * 200 + ", three")
          first.await
          // The end was that writer's, not the FIFO's: the next writer is heard too.
          val second = Future(send("again"))
          assertEquals(hear(), "again")
          second.await
        }
      }
    }
  }

  test("a FIFO with no reader cannot be opened for writing: its use fails") {
    withTempDir { dir =>
      running { io ?=>
        val path = dir.resolve("fifo")
        mkfifo(path)
        intercept[java.io.IOException] {
          Scope:
            val sink = fifo.writer(path.toString)(using io)
            Stream(encoded("unheard")).through(sink.writes).foreachDrop
        }
      }
    }
  }
}
