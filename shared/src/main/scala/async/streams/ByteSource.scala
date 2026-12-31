package gears.async.streams

import gears.async.Async

import language.experimental.captureChecking

/** Something bytes are read from, as they come: a connection, or the read end of a FIFO. */
trait ByteSource:

  /** What came next, however much of it has arrived, or `null` at the end. Waits until there is something. Fails with
    * the `IOException` of a read that failed. Reads made at once from several futures each get a different part of what
    * arrives.
    *
    * This is the read the others are made of: it allocates nothing for a chunk but the chunk.
    */
  def readOrNull()(using Async^): Bytes | Null

  /** `readOrNull`, with `None` for the end. */
  final def read()(using Async^): Option[Bytes] = Option(readOrNull())

  /** What comes, as it arrives, until the end: `readOrNull` as a stream, which fails as a read does. */
  def reads: Stream[Bytes]^{this} = Stream.untilNull(readOrNull())

/** Something bytes are written to, in order: a connection, or the write end of a FIFO. */
trait ByteSink:

  /** Writes all of `bytes`, and returns once they have been taken: a reader that is slow holds the caller here. Fails
    * with the `IOException` of a write that failed. Writes made at once from several futures go out one whole chunk
    * after another, in the order they got their turn.
    *
    * A write that fails, or is cancelled before all of it has gone, leaves the output cut short within its chunk: every
    * write after it fails with an `IOException`, since nothing can follow half a chunk.
    */
  def write(bytes: Bytes)(using Async^): Unit

  /** Writes a stream's chunks, in order, and emits nothing: `write` for a stream, which fails as a write does. The
    * output is not ended when the stream is.
    */
  def writes(upstream: Stream[Bytes]^): Stream[Nothing]^{upstream, this} = upstream.sink(write)
