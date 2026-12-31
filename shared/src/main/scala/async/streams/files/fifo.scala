package gears.async.streams.files

import gears.async.Async
import gears.async.Semaphore
import gears.async.io.Fifos
import gears.async.io.Io
import gears.async.streams.Buffers
import gears.async.streams.ByteSink
import gears.async.streams.ByteSource
import gears.async.streams.Scope
import gears.async.streams.StreamApp
import gears.async.streams.handle

import language.experimental.captureChecking
import language.experimental.separationChecking

/** The ends of FIFOs: named pipes, which there are already, at paths. */
object fifo:

  /** The read end of the FIFO at `path`, opened without waiting for a writer and closed when the scope ends. It is at
    * its end while no writer has the FIFO open, and has more once one does: `reads` ends there, and may be run again
    * for the next writer. It reads up to `bufferSize` bytes at a time, into a buffer made as the platform makes them.
    */
  def reader(path: String, bufferSize: Int = 8192)(using
      io: Io[Fifos],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): ByteSource^{s} = Scope.extend:
    val pool = Buffers.open(bufferSize, sets = 1, perSet = 1)(support.buffers()) // first, so that it is freed last
    val set = pool.hold()
    val reads = Semaphore(1)
    Scope.defer(reads.withPermit(())) // whatever still reads fails as the end is closed, and is waited for
    val end = handle[io.ops.Readable](io.ops.openFifoForReading(path, _), io.ops.close(_))
    ByteSource.reading(end, set, at = 0, reads, endsOnce = false)

  /** The write end of the FIFO at `path`, closed when the scope ends, which is the end its reader then reads. Opening
    * it fails while the FIFO has no reader. It writes up to `bufferSize` bytes at a time.
    */
  def writer(path: String, bufferSize: Int = 8192)(using
      io: Io[Fifos],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): ByteSink^{s} = Scope.extend:
    val pool = Buffers.open(bufferSize, sets = 1, perSet = 1)(support.buffers())
    val set = pool.hold()
    val writes = Semaphore(1)
    Scope.defer(writes.withPermit(())) // as for a reader
    val end = handle[io.ops.Writable](io.ops.openFifoForWriting(path, _), io.ops.close(_))
    ByteSink.writing(end, set, at = 0, writes)
