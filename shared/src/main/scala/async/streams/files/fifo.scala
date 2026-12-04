package gears.async.streams.files

import gears.async.io.Fifos
import gears.async.io.Io
import gears.async.io.Slot
import gears.async.streams.Buffers
import gears.async.streams.ByteSink
import gears.async.streams.ByteSource
import gears.async.streams.Resource
import gears.async.streams.StreamApp

/** The ends of FIFOs: named pipes, which there are already, at paths. */
object fifo:

  /** The read end of the FIFO at `path`, opened without waiting for a writer and closed when it is released. It is at
    * its end while no writer has the FIFO open, and has more once one does: `reads` ends there, and may be run again
    * for the next writer. It reads up to `bufferSize` bytes at a time, into a buffer made as the platform makes them.
    */
  def reader(path: String, bufferSize: Int = 8192)(using
      io: Io[Fifos],
      support: StreamApp.IoSupport
  ): Resource[ByteSource] = Resource:
    val pool = Buffers(bufferSize, 1)(support.buffers.acquire()) // first, so that it is freed last
    val end = Resource
      .bracket {
        val slot = Slot[io.ops.Readable]()
        io.perform(io.ops.openFifoForReading(path, slot))
        slot.clear()
      }(end => io.perform(io.ops.close(end)))
      .acquire()
    ByteSource.reading(end, pool.borrowed.acquire(), endsOnce = false)

  /** The write end of the FIFO at `path`, closed when it is released, which is the end its reader then reads. Opening
    * it fails while the FIFO has no reader. It writes up to `bufferSize` bytes at a time.
    */
  def writer(path: String, bufferSize: Int = 8192)(using
      io: Io[Fifos],
      support: StreamApp.IoSupport
  ): Resource[ByteSink] = Resource:
    val pool = Buffers(bufferSize, 1)(support.buffers.acquire())
    val end = Resource
      .bracket {
        val slot = Slot[io.ops.Writable]()
        io.perform(io.ops.openFifoForWriting(path, slot))
        slot.clear()
      }(end => io.perform(io.ops.close(end)))
      .acquire()
    ByteSink.writing(end, pool.borrowed.acquire())
