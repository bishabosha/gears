package gears.async.io.testkit

import gears.async.Async
import gears.async.io.Blocking
import gears.async.io.Io
import gears.async.io.Slot
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Stream

import java.nio.charset.Charset
import java.nio.charset.StandardCharsets
import scala.scalanative.posix.langinfo.*
import scala.scalanative.posix.locale.*
import scala.scalanative.posix.poll.*
import scala.scalanative.posix.pollOps.*
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

/** The program's standard input, for `StreamApp.IoSupport`'s console, as this platform has it. */
object StandardInput:

  /** The standard input, a read at a time, each a blocking op of the backend's: until its end. A read waits for the
    * input to have something a little at a time, and looks between for the op having been cancelled, so that it does
    * not wait for a line that nobody will type.
    */
  def reads()(using io: Io[Blocking]): Stream[Chunk[Byte]] =
    val bytes = new Array[Byte](8192)
    val read = Slot[Chunk[Byte]]()
    Stream.untilNull:
      io.perform(
        io.ops.blocking(
          () =>
            val waiting = stackalloc[struct_pollfd]()
            waiting.fd = 0
            waiting.events = POLLIN.toShort
            while poll(waiting, 1.toUSize, 100) == 0 do
              if Thread.interrupted() then throw new InterruptedException("The read of the input was cancelled")
            val count = System.in.read(bytes)
            if count <= 0 then Chunk.empty else ByteChunk.wrap(java.util.Arrays.copyOf(bytes, count))
          ,
          read
        )
      )
      val chunk = read.clear()
      if chunk.isEmpty then null else chunk

  /** What the input is text in: the codeset of the locale the program was started in, or UTF-8 where that is not one
    * there is a decoder for. Found once, when it is first asked for, which may read the locale's definition from a
    * file.
    *
    * The process's locale for characters is set to the one it was started in for as long as it takes to ask, and then
    * put back as it was: it is the whole process's, and what else reads it is not to find it changed. (A locale object
    * of its own, `newlocale`, would not touch it at all, but Scala Native 0.5.13 has the wrong `LC_CTYPE_MASK` for
    * macOS, and gives the C locale's codeset.)
    */
  lazy val charset: Charset =
    val before = setlocale(LC_CTYPE, null)
    val was = if before == null then null else fromCString(before) // copied: the next call may reuse its memory
    val named =
      if setlocale(LC_CTYPE, c"") == null then ""
      else
        try fromCString(nl_langinfo(CODESET))
        finally if was != null then Zone(setlocale(LC_CTYPE, toCString(was)))
    if named.nonEmpty && Charset.isSupported(named) then Charset.forName(named) else StandardCharsets.UTF_8

/** The program's standard output, for `StreamApp.IoSupport`'s console, as this platform has it. */
object StandardOutput:

  /** Writes `line` and the end of a line, as a blocking op of the backend's, since the write may wait: for a terminal
    * that is slow, or a pipe that is full.
    */
  def printLine(line: String)(using io: Io[Blocking], async: Async): Unit =
    io.perform(io.ops.blocking { () =>
      System.out.println(line)
      System.out.flush()
    })
