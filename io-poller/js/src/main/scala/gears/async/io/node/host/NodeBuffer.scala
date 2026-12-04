package gears.async.io.node.host

import gears.async.streams.BufferBytes

import java.nio.ByteBuffer
import scala.scalajs.js
import scala.scalajs.js.typedarray.TypedArrayBuffer
import scala.scalajs.js.typedarray.TypedArrayBufferOps.*
import scala.scalajs.js.typedarray.Uint8Array

/** Bytes between the caller's buffers and Node's chunks, which are `Uint8Array`s, as Node's own `Buffer` is: the
  * backend has them as that throughout, and reaches a `ByteBuffer` through the memory under one. Node keeps a chunk it
  * is given until it has sent it, and hands over chunks of its own, so bytes are copied between a chunk and a buffer,
  * of any kind: on the heap, direct or read-only. A direct buffer is the one that costs a single copy, of the block;
  * the others cost two.
  */
private[node] object NodeBuffer {

  // A buffer on the heap is an array of WebAssembly's, which JavaScript cannot reach, and an array converted to one of
  // JavaScript's goes a byte at a call across. So its bytes cross as the core's chunks do (`BufferBytes`): to a chunk
  // 32 at a call, as eight words that JavaScript writes in, and from a chunk all at one call, as a string that
  // WebAssembly reads without leaving, which is 0.8 ns a byte where handing them over 32 at a call, as words, took 6.6.

  /** The bytes remaining in `bufs`, together. */
  def remaining(bufs: Array[ByteBuffer]): Long = {
    var total = 0L
    var i = 0
    while i < bufs.length do {
      total += bufs(i).remaining()
      i += 1
    }
    total
  }

  /** `remaining(bufs)`, or `Int.MaxValue` if it is more. */
  def room(bufs: Array[ByteBuffer]): Int = math.min(remaining(bufs), Int.MaxValue.toLong).toInt

  /** A chunk of Node's as a buffer over the same memory, at position 0 with its limit at the chunk's length. */
  def wrap(chunk: Uint8Array): ByteBuffer = TypedArrayBuffer.wrap(chunk.buffer, chunk.byteOffset, chunk.length)

  /** Copies `count` bytes of `chunk`, from `from`, into `buf` at its position, which they advance. A direct buffer is
    * memory JavaScript has, so the bytes are copied as a block; one on the heap is an array of WebAssembly's, which
    * JavaScript cannot reach, so they cross as a string, at one call. Byte by byte, each crossing between the two, is
    * what is left for a buffer that is neither.
    */
  private def put(buf: ByteBuffer, chunk: Uint8Array, from: Int, count: Int): Unit =
    if buf.hasArrayBuffer() then {
      val position = buf.position()
      NodeGlue.copyIn(chunk, from, count, buf.arrayBuffer(), buf.arrayBufferOffset() + position)
      buf.position(position + count)
    } else if buf.hasArray() then {
      BufferBytes.copyInto(
        chunk.buffer,
        chunk.byteOffset + from,
        count,
        buf.array(),
        buf.arrayOffset() + buf.position()
      )
      buf.position(buf.position() + count)
    } else buf.put(wrap(chunk.subarray(from, from + count))): Unit

  /** Copies `count` bytes of `buf`, from its position, which they advance, into `chunk` at `at`: as `put` does. A
    * read-only buffer hides its memory, and is copied by way of an array.
    */
  private def get(buf: ByteBuffer, chunk: Uint8Array, at: Int, count: Int): Unit =
    if buf.hasArrayBuffer() then {
      val position = buf.position()
      NodeGlue.copyOut(buf.arrayBuffer(), buf.arrayBufferOffset() + position, count, chunk, at)
      buf.position(position + count)
    } else if buf.hasArray() then {
      BufferBytes.put(buf.array(), buf.arrayOffset() + buf.position(), count, chunk, at)
      buf.position(buf.position() + count)
    } else {
      // Read-only, on the heap: its array is hidden, so it is copied out first.
      val bytes = new Array[Byte](count)
      buf.get(bytes)
      BufferBytes.put(bytes, 0, count, chunk, at)
    }

  /** Copies the first `count` bytes of `chunk` into `buf`, which has room for them. */
  def fillFrom(buf: ByteBuffer, chunk: Uint8Array, count: Int): Unit = if count > 0 then put(buf, chunk, 0, count)

  /** Copies `chunk` into `bufs` in order, each filled before the next is begun; `chunk` is no longer than their room.
    */
  def fill(bufs: Array[ByteBuffer], chunk: Uint8Array): Unit = {
    var from = 0
    var i = 0
    while from < chunk.length do {
      val buf = bufs(i)
      val count = math.min(buf.remaining(), chunk.length - from)
      if count > 0 then {
        put(buf, chunk, from, count)
        from += count
      }
      i += 1
    }
  }

  /** Takes `n` bytes out of `bufs` in order, each drained before the next is begun, as a chunk for Node to keep. */
  def drain(bufs: Array[ByteBuffer], n: Int): Uint8Array = {
    val chunk = NodeGlue.allocate(n)
    var at = 0
    var i = 0
    while at < n do {
      val buf = bufs(i)
      val count = math.min(buf.remaining(), n - at)
      if count > 0 then {
        get(buf, chunk, at, count)
        at += count
      }
      i += 1
    }
    chunk
  }

  /** The first `n` bytes of `bufs` in order, as a chunk for Node to keep, the buffers left as they were. */
  def copy(bufs: Array[ByteBuffer], n: Int): Uint8Array = {
    val chunk = NodeGlue.allocate(n)
    var at = 0
    var i = 0
    while at < n do {
      val buf = bufs(i)
      val count = math.min(buf.remaining(), n - at)
      if count > 0 then {
        if buf.hasArrayBuffer() then
          NodeGlue.copyOut(buf.arrayBuffer(), buf.arrayBufferOffset() + buf.position(), count, chunk, at)
        else get(buf.duplicate(), chunk, at, count)
        at += count
      }
      i += 1
    }
    chunk
  }

  /** Passes over `n` bytes of `bufs` in order, as a write that took them does. */
  def skip(bufs: Array[ByteBuffer], n: Int): Unit = {
    var left = n
    var i = 0
    while left > 0 do {
      val buf = bufs(i)
      val step = math.min(buf.remaining(), left)
      buf.position(buf.position() + step)
      left -= step
      i += 1
    }
  }
}
