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
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.Semaphore

/** The program's standard input, for `StreamApp.IoSupport`'s console, as this platform has it. */
object StandardInput:

  /** The standard input, a read at a time, each a blocking op of the backend's: until its end.
    *
    * The op's code runs on a virtual thread, where an interrupt does not wake a read of the input that is waiting (it
    * is noticed only when the read returns). So the reads are made by one thread of the platform's, each when it is
    * asked for, and the op waits for what that thread read, which an interrupt does wake. A read that is cancelled
    * loses nothing: what it would have read is the next read's.
    */
  def reads()(using io: Io[Blocking]): Stream[Chunk[Byte]] =
    val read = Slot[Chunk[Byte]]()
    Stream.untilNull:
      io.perform(io.ops.blocking(() => Reader.next(), read))
      val chunk = read.clear()
      if chunk.isEmpty then null else chunk

  /** The one reader of the input there is, whoever asks. */
  private object Reader:
    private val asked = new Semaphore(0)
    private val answers = new LinkedBlockingQueue[Chunk[Byte] | Throwable]()
    private var awaited = false // a read was asked for whose answer nobody has taken; under this object's lock
    private var last: Chunk[Byte] | Throwable | Null = null // the end, or the failure, once there is one

    private lazy val thread: Thread =
      val in = new java.io.FileInputStream(java.io.FileDescriptor.in).getChannel
      val buffer = ByteBuffer.allocate(8192)
      val reading: Runnable = () =>
        var more = true
        while more do
          asked.acquire()
          val answer: Chunk[Byte] | Throwable =
            try
              buffer.clear()
              if in.read(buffer) < 0 then Chunk.empty
              else
                buffer.flip()
                ByteChunk.fromBuffer(buffer)
            catch case scala.util.control.NonFatal(e) => e
          more = answer match
            case chunk: Chunk[Byte] @unchecked => chunk.nonEmpty
            case _                             => false
          answers.put(answer)
      Thread.ofPlatform().daemon().name("gears-standard-input").start(reading)

    /** The next of the input, empty at its end, waiting for it: interruptibly, and then it is still the next. */
    def next(): Chunk[Byte] =
      val answer = synchronized {
        if last != null then last.nn
        else
          if !awaited then
            awaited = true
            thread
            asked.release()
          val taken = answers.take()
          awaited = false
          taken match
            case chunk: Chunk[Byte] @unchecked if chunk.nonEmpty => ()
            case ended                                           => last = ended
          taken
      }
      answer match
        case failure: Throwable            => throw failure
        case chunk: Chunk[Byte] @unchecked => chunk

  /** What the input is text in: what the JVM found the locale to say (`stdin.encoding`), or its own default. */
  def charset: Charset =
    val named = System.getProperty("stdin.encoding")
    if named != null && Charset.isSupported(named) then Charset.forName(named) else Charset.defaultCharset()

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
