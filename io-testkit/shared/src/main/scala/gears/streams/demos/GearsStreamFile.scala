package gears.streams.demos

import gears.async.Async
import gears.async.io.Fifos
import gears.async.io.Io
import gears.async.io.RegularFiles
import gears.async.io.testkit.HostFiles
import gears.async.io.testkit.HostPath
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.Text
import gears.async.streams.files.fifo
import gears.async.streams.files.file

import java.nio.charset.StandardCharsets
import scala.concurrent.duration.*

import language.experimental.captureChecking

/** `GearsFileRead` and `GearsFileWrite` with the streams: a FIFO's ends are a stream of bytes and a pipe for them. And
  * a regular file, which the plain demos have none for: written from a stream, then read back as one, and in pieces at
  * once.
  */
object GearsStreamFile {

  private def report(message: String)(using support: StreamApp.IoSupport): Stream[Nothing] =
    Stream.evalSink(support.console.printLine(message))

  /** Reads a FIFO as its writers write it. The read end's bytes are a stream that ends when no writer has the FIFO
    * open, so each writer is a run of that stream, and the reader is the run repeated.
    */
  def read(path: String)(using io: Io[Fifos], async: Async, support: StreamApp.IoSupport): Unit = {
    import support.console.printLine
    printLine(s"attempt to open file $path")
    Scope {
      val source = fifo.reader(path, bufferSize = 1024)
      // What one writer sent, to its end: nothing, while there is no writer.
      val writer = Stream.evalSink {
        var contents: Chunk[Byte] = Chunk.empty
        for chunk <- source.reads do
          printLine(s"actually read ${chunk.size} bytes")
          contents ++= chunk
        if contents.nonEmpty then
          printLine(s"End of file reached. Contents are ${contents.size} long.")
          printLine(s"File contents: `${Text.decode(contents, StandardCharsets.UTF_8)}`")
      }
      // Nothing says that a writer has opened the FIFO: it is looked at again shortly.
      (report("opened file; starting to read...") ++ (writer ++ Stream.sleep(50.millis)).repeat).foreachDrop
    }
  }

  /** Writes the message to a FIFO again and again, until its reader goes or the program is stopped. */
  def write(path: String, message: String)(using io: Io[Fifos], async: Async, support: StreamApp.IoSupport): Unit = {
    import support.console.printLine
    val bytes = Text.encode(message, StandardCharsets.UTF_8)
    printLine(s"attempt to open file $path")
    Scope {
      val sink = fifo.writer(path)
      val writing = Stream
        .of(bytes)
        .repeat
        .evalSink { message =>
          sink.write(message) // returns once the FIFO has taken all of it
          printLine(s"actually wrote ${message.size} bytes")
        }
      (report("opened file; starting to write...") ++ writing).foreachDrop
    }
  }

  /** How many bytes each of the reads made at once asks for. */
  private inline val Block = 4096

  class HostDir(private[HostDir] val path: HostPath):
    def resolve(rel: String): HostPath = path.resolve(rel)
  object HostDir {
    def makeDir(name: String)(using Scope^, Async^): HostDir^ =
      Scope.bracket(HostDir(HostFiles.createTempDirectory("gears-stream-file")))(h => HostFiles.deleteDirectory(h.path))
  }

  /** Writes `lines` lines to a file of its own from a stream, syncs it, and reads it back twice: from start to end as a
    * stream of lines, and in blocks read `parallelism` at once, put back in order (`parEvalMap`). The two must agree
    * with what was written.
    */
  def run(
      lines: Int,
      parallelism: Int
  )(using io: Io[RegularFiles], async: Async, support: StreamApp.IoSupport): Unit = {
    import support.console.printLine
    require(lines > 0 && parallelism > 0, "lines and parallelism are positive")
    Scope {
      val dir = HostDir.makeDir("gears-stream-file")
      val path = dir.resolve("lines.txt")
      HostFiles.write(path, Array.emptyByteArray) // opening a file neither makes it nor empties it
      def line(n: Int) = s"line $n of $lines"
      def sum(bytes: Chunk[Byte]): Long = bytes.toArray.foldLeft(0L)((total, b) => total + (b & 0xff))

      // Written a hundred lines at a time, each write where the last ended, then synced.
      var written = 0L
      var writtenSum = 0L
      Scope {
        val out = file.open(path.toString, write = true)
        Stream((1 to lines).grouped(100).toSeq*)
          .map(group => Text.encode(group.map(line(_) + "\n").mkString, StandardCharsets.UTF_8))
          .map { chunk =>
            written += chunk.size
            writtenSum += sum(chunk)
            chunk
          }
          .through(out.writes())
          .foreachDrop
        out.sync()
      }
      printLine(s"wrote $lines lines, $written bytes, to $path, and synced")

      Scope {
        val in = file.open(path.toString, concurrency = parallelism)
        // From start to end, as lines.
        val read = in.reads().through(Text.decoding(StandardCharsets.UTF_8)).through(Text.lines).runToList
        printLine(s"read back ${read.length} lines; the last: `${read.lastOption.getOrElse("")}`")
        check(read == (1 to lines).map(line).toList, "the lines read are not the lines written")

        // And in blocks, several read at once, each at its own offset, in the order of the file.
        val offsets = 0L.until(written, Block.toLong)
        var blocks = 0
        var total = 0L
        var totalSum = 0L
        Stream(offsets*)
          .parEvalMap(parallelism)(offset => in.read(offset, Block))
          .sink { block =>
            blocks += 1
            total += block.size
            totalSum += sum(block)
          }
          .foreachDrop
        printLine(s"read back $total bytes in $blocks blocks of $Block, $parallelism at once")
        check(total == written && totalSum == writtenSum, s"$total bytes read in blocks, of $written written")
        check(in.read(written).isEmpty, "there is something past the end of the file")
      }
    }
  }

  private def check(ok: Boolean, what: => String): Unit =
    if !ok then throw new IllegalStateException(s"stream-file: $what")
}
