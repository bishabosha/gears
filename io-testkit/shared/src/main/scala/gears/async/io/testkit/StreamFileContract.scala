package gears.async.io
package testkit

import gears.async.Async
import gears.async.Future
import gears.async.streams.Chunk
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.Text
import gears.async.streams.files.file

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

/** The streams' regular files (`gears.async.streams.files.file`) over a backend with regular files. */
trait StreamFileContract extends FileSystemFixture {
  val backend: Backend { type Interface <: RegularFiles }

  private given StreamApp.IoSupport:
    object console extends Console:
      def printLine(msg: String)(using Async): Unit = ()
    def buffers: Resource[Int => ByteBuffer] = Resource:
      val arena = BufferArena.open()
      Resource.onRelease(arena.close())
      arena.allocate

  private def encoded(text: String): Chunk[Byte] = Text.encode(text, StandardCharsets.UTF_8)
  private def decoded(bytes: Chunk[Byte]): String = Text.decode(bytes, StandardCharsets.UTF_8)

  test("a stream written to a file is the file, read back as a stream a buffer's worth at a time") {
    withTempDir { dir =>
      running { io ?=>
        val path = dir.resolve("written.txt")
        HostFiles.write(path, Array.emptyByteArray)
        val parts = List("first ", "x" * 5000, " last")
        Stream
          .resource(file.open(path.toString, write = true, bufferSize = 1024)(using io))
          .flatMap(out => Stream(parts.map(encoded)*).through(out.writes()) ++ Stream.evalSink(out.sync()))
          .foreachDrop
        assertEquals(HostFiles.readString(path), parts.mkString)
        file.open(path.toString, bufferSize = 1024)(using io).use { in =>
          val chunks = in.reads().runToList
          assert(chunks.forall(c => c.size > 0 && c.size <= 1024), chunks.map(_.size).toString)
          assertEquals(chunks.map(decoded).mkString, parts.mkString)
          assertEquals(decoded(in.reads(from = 5006).runToList.foldLeft(Chunk.empty[Byte])(_ ++ _)), " last")
        }
      }
    }
  }

  test("a file is read and written at offsets: as much as is asked for, less at the end, nothing past it") {
    withTempDir { dir =>
      running { io ?=>
        val path = dir.resolve("offsets.txt")
        HostFiles.write(path, "0123456789".getBytes(StandardCharsets.UTF_8))
        file.open(path.toString, write = true, bufferSize = 4)(using io).use { out =>
          out.write(3, encoded("abcdef")) // more than a buffer's worth, over what was there
          out.write(10, encoded("+end")) // and past the end
        }
        assertEquals(HostFiles.readString(path), "012abcdef9+end")
        file.open(path.toString, bufferSize = 4)(using io).use { in =>
          assertEquals(in.bufferSize, 4)
          assertEquals(decoded(in.read(0)), "012a") // a buffer's worth, when no more is asked for
          assertEquals(decoded(in.read(2, max = 9)), "2abcdef9+") // more than a buffer's worth
          assertEquals(decoded(in.read(11, max = 100)), "end") // to the end, and no further
          assertEquals(in.read(14).size, 0)
          assertEquals(in.read(1000).size, 0)
          assertEquals(in.read(0, max = 0).size, 0)
          intercept[IllegalArgumentException](in.read(-1))
        }
      }
    }
  }

  test("as many reads at once as the file has buffers for, in pieces put back in order") {
    withTempDir { dir =>
      running { io ?=>
        val path = dir.resolve("blocks.txt")
        val contents = (1 to 2000).map(n => s"line $n\n").mkString
        HostFiles.write(path, contents.getBytes(StandardCharsets.UTF_8))
        file.open(path.toString, bufferSize = 256, concurrency = 2)(using io).use { in =>
          val offsets = 0L.until(contents.length.toLong, 1000L)
          val blocks = Stream(offsets*).parEvalMap(8)(offset => in.read(offset, max = 1000)).runToList
          assertEquals(blocks.map(decoded).mkString, contents)
          // Six reads begun at once, with buffers for two: each waits its turn for a buffer, and none is lost.
          val reads = (0 until 6).map(i => Future(decoded(in.read(i * 7L, max = 7))))
          assertEquals(reads.map(_.await).mkString, contents.take(42))
        }
      }
    }
  }

  test("a file that is not there, or not a file, fails the stream that opens it") {
    withTempDir { dir =>
      running { io ?=>
        intercept[java.io.IOException] {
          Stream.resource(file.open(dir.resolve("missing").toString)(using io)).flatMap(_.reads()).foreachDrop
        }
        intercept[java.io.IOException] {
          Stream.resource(file.open(dir.toString)(using io)).flatMap(_.reads()).foreachDrop
        }
      }
    }
  }
}
