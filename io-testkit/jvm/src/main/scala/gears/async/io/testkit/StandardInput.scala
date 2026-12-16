package gears.async.io.testkit

import gears.async.Async
import gears.async.io.Blocking
import gears.async.io.Io
import gears.async.io.Slot
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Stream

import java.nio.ByteBuffer
import java.nio.charset.Charset

/** The program's standard input, for `StreamApp.IoSupport`'s console, as this platform has it. */
object StandardInput:

  /** The standard input, a read at a time, each a blocking op of the backend's: until its end.
    *
    * It is read through a channel, so that a read that is waiting when its op is cancelled is interrupted, and does not
    * wait for a line that nobody will type. Interrupting it closes the channel, as the JDK does: after a read that was
    * cancelled, nothing more is read of the input, and a read that is tried fails.
    */
  def reads()(using io: Io[Blocking]): Stream[Chunk[Byte]] =
    val buffer = ByteBuffer.allocate(8192)
    val read = Slot[Chunk[Byte]]()
    Stream.untilNull:
      io.perform(
        io.ops.blocking(
          () =>
            buffer.clear()
            if in.read(buffer) < 0 then Chunk.empty
            else
              buffer.flip()
              ByteChunk.fromBuffer(buffer)
          ,
          read
        )
      )
      val chunk = read.clear()
      if chunk.isEmpty then null else chunk

  /** The one input there is, whoever reads it. */
  private lazy val in = new java.io.FileInputStream(java.io.FileDescriptor.in).getChannel

  /** What the input is text in: what the JVM found the locale to say of it (`stdin.encoding`, which a JVM has from 25),
    * or of the system (`native.encoding`), or its own default. The default is the last asked, as it is UTF-8 from 18
    * whatever the locale, and input that is piped is in the locale's, as it is typed.
    */
  def charset: Charset =
    def named(property: String): Charset | Null =
      val name = System.getProperty(property)
      // A name that could be no charset's is refused by throwing, and is as good as one there is none for.
      try if name != null && Charset.isSupported(name) then Charset.forName(name) else null
      catch case _: IllegalArgumentException => null
    val stdin = named("stdin.encoding")
    if stdin != null then stdin
    else
      val native = named("native.encoding")
      if native != null then native else Charset.defaultCharset()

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
