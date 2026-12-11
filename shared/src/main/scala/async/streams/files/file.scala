package gears.async.streams.files

import gears.async.Async
import gears.async.io.Io
import gears.async.io.RegularFiles
import gears.async.io.Slot
import gears.async.streams.Buffers
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Pipe
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.streams.StreamApp

import language.experimental.captureChecking

/** A regular file, read and written at offsets: nothing it does depends on a position kept between calls, so several
  * may read and write it at once, each somewhere else, as many as it has buffers for.
  */
trait RegularFile:

  /** The most that one system call reads or writes of it, in bytes. */
  def bufferSize: Int

  /** The bytes at `offset`: `max` of them, or as many as there are before the end of the file, none if `offset` is at
    * the end or past it. Fails with the `IOException` of a read that failed.
    */
  def read(offset: Long, max: Int = bufferSize)(using Async^): Chunk[Byte]

  /** Writes all of `bytes` at `offset`, over what was there and past the end if they reach it. Fails with the
    * `IOException` of a write that failed, some of the bytes perhaps written.
    */
  def write(offset: Long, bytes: Chunk[Byte])(using Async^): Unit

  /** Returns once what was written has been handed to the device, as `fsync` does. */
  def sync()(using Async^): Unit

  /** The file from `from` to its end, a buffer's worth at a time, each read where the last one ended. */
  def reads(from: Long = 0): Stream[Chunk[Byte]]^{this} = Stream.withEmitter { emit =>
    var offset = from
    var more = true
    while more do
      val chunk = read(offset)
      if chunk.isEmpty then more = false
      else
        offset += chunk.size
        emit(chunk)
  }

  /** Writes a stream's chunks one after another, the first at `from`, and emits nothing. */
  def writes(from: Long = 0): (chunks: Stream[Chunk[Byte]]^) ->{this} Stream[Nothing]^{chunks, this} = chunks =>
    Stream.evalSink {
      var offset = from
      for chunk <- chunks do
        write(offset, chunk)
        offset += chunk.size
    }

/** Regular files, at paths. */
object file:

  /** The file at `path`, opened for reading, or for writing with `write`, and closed when it is released. It is a file
    * that exists: opening one for writing neither makes it nor empties it. `concurrency` reads and writes can be under
    * way at once, each with a buffer of `bufferSize` bytes for as long as it lasts; one made beyond that waits. The
    * buffers are the file's own, made as the platform makes them (`support.buffers`).
    */
  def open(path: String, write: Boolean = false, bufferSize: Int = 8192, concurrency: Int = 4)(using
      io: Io[RegularFiles],
      support: StreamApp.IoSupport
  ): Resource[RegularFile] = Resource:
    val pool = Buffers(bufferSize, concurrency)(support.buffers.acquire()) // first, so that it is freed last
    val handle = Resource
      .bracket {
        val slot = Slot[io.ops.File]()
        io.perform(io.ops.open(path, write, slot))
        slot.clear()
      }(file => io.perform(io.ops.close(file)))
      .acquire()
    val size = bufferSize
    new RegularFile:
      def bufferSize: Int = size

      def read(offset: Long, max: Int)(using Async^): Chunk[Byte] =
        require(offset >= 0 && max >= 0, s"An offset and a length are not negative: $offset, $max")
        pool.borrowed.use { buf =>
          var read: Chunk[Byte] = Chunk.empty
          var atEnd = false
          while !atEnd && read.size < max do
            buf.clear()
            buf.limit(math.min(buf.capacity(), max - read.size))
            io.perform(io.ops.read(handle, buf, offset + read.size)) // an op for each offset
            buf.flip()
            if buf.hasRemaining then read ++= ByteChunk.fromBuffer(buf)
            else atEnd = true // a read that adds nothing is the end of the file
          read
        }

      def write(offset: Long, bytes: Chunk[Byte])(using Async^): Unit =
        require(offset >= 0, s"An offset is not negative: $offset")
        pool.borrowed.use { buf =>
          var at = offset
          var rest = bytes
          while rest.nonEmpty do
            val (now, later) = rest.splitAt(buf.capacity())
            buf.clear()
            ByteChunk.copyToBuffer(now, buf)
            buf.flip()
            while buf.hasRemaining() do // a write may take only part of what remains
              val before = buf.remaining()
              io.perform(io.ops.write(handle, buf, at))
              at += before - buf.remaining()
            rest = later
        }

      def sync()(using Async^): Unit = io.perform(io.ops.sync(handle))
