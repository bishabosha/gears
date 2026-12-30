package gears.async.streams

import gears.async.Async

import java.nio.ByteBuffer

import language.experimental.captureChecking

/** What a source gives, held until it is asked for: by the count, as a frame's bytes are, or up to a byte that is
  * looked for, as a line's are. It is how a protocol is read from a source that cuts its bytes anywhere.
  * {{{
  * val reader = ByteReader(connection)
  * if reader.need(4) then
  *   val length = reader.take(4).intAt(0)
  *   if reader.need(length) then handle(reader.take(length))
  * }}}
  * Nothing is copied: what it holds is the bytes that were read, joined, and what is taken is cut from them. It is one
  * reader's at a time.
  *
  * It is a source itself, of what it holds and then of what `source` gives: whoever reads it takes over where the
  * counts and the lines left off.
  */
final class ByteReader(source: ByteSource^, already: Bytes = Bytes.empty) extends ByteSource:
  private var held: Bytes = already
  private var total = already.size.toLong
  private var ended = false

  /** How many bytes are held: read, and not yet taken. */
  def available: Int = held.size

  /** How many bytes there have been so far, those of `already` too. */
  def received: Long = total

  /** Whether the source was read to its end: what is held is all that is left. */
  def atEnd: Boolean = ended

  /** Reads once more, and holds what that gave after what is held: whether there was more. */
  def fill()(using Async^): Boolean =
    val chunk = if ended then null else source.readOrNull()
    if chunk == null then
      ended = true
      false
    else
      total += chunk.size
      held = held ++ chunk
      true

  /** Whether `count` bytes are held: with less, more is read until they are, or the source ends. */
  def need(count: Int)(using Async^): Boolean =
    while held.size < count && fill() do ()
    held.size >= count

  /** The byte at `index` of what is held. */
  def apply(index: Int): Byte = held(index)

  /** Where `byte` first is in what is held, from `from` on: -1 if it is not there. */
  def indexOf(byte: Byte, from: Int = 0): Int = held.indexOf(byte, from)

  /** The first `count` bytes of what is held, which are held no more: all of it, if that is less. */
  def take(count: Int): Bytes =
    val (taken, rest) = held.splitAt(count)
    held = rest
    taken

  /** Drops the first `count` bytes of what is held. */
  def skip(count: Int): Unit = held = held.drop(count)

  /** Up to `most` bytes of what is next: of what is held, where something is, and else of one more read. `null` at the
    * end.
    */
  def readOrNull(most: Long)(using Async^): Bytes | Null =
    // A read that gave no bytes is not the end, and is nothing to give.
    while held.isEmpty do if !fill() then return null
    if most >= held.size then
      val all = held
      held = Bytes.empty
      all
    else take(most.toInt)

  def readOrNull()(using Async^): Bytes | Null = readOrNull(Long.MaxValue)

  /** Where nothing is held, what is next is lent as the source lends it. */
  override private[async] def readBuffer(f: ByteBuffer^ => Unit)(using Async^): Boolean =
    if held.nonEmpty then super.readBuffer(f)
    else if ended then false
    else
      val more = source.readBuffer: bytes =>
        total += bytes.remaining
        f(bytes)
      if !more then ended = true
      more
