package gears.async.io.node.host

import gears.async.streams.BufferBytes

import java.nio.ByteBuffer
import scala.scalajs.js
import scala.scalajs.js.typedarray.TypedArrayBuffer
import scala.scalajs.js.typedarray.TypedArrayBufferOps.*
import scala.scalajs.js.typedarray.Uint8Array

/** Transfers bytes between Java `ByteBuffer`s and Node `Uint8Array` chunks. Because Node retains submitted chunks until
  * transmitted and returns its own chunks on reads, bytes are copied across the boundary: direct buffers backed by a JS
  * `ArrayBuffer` take a single block copy, while heap or read-only buffers require an extra copy.
  */
private[node] object NodeBuffer {

  // A buffer on the heap is an array of WebAssembly's, which JavaScript cannot reach, and an array converted to one of
  // JavaScript's goes a byte at a call across. So its bytes cross as the core's chunks do (`BufferBytes`): to a chunk
  // 32 at a call, as eight words that JavaScript writes in, and from a chunk all at one call, as a string that
  // WebAssembly reads without leaving, which is 0.8 ns a byte where handing them over 32 at a call, as words, took 6.6.

  /** Returns the total number of remaining bytes across `bufs`. */
  def remaining(bufs: Array[ByteBuffer]): Long = {
    var total = 0L
    var i = 0
    while i < bufs.length do {
      total += bufs(i).remaining()
      i += 1
    }
    total
  }

  /** Returns `remaining(bufs)` clamped to `Int.MaxValue`. */
  def room(bufs: Array[ByteBuffer]): Int = math.min(remaining(bufs), Int.MaxValue.toLong).toInt

  /** Wraps `chunk` zero-copy as a `ByteBuffer` positioned at `0` with limit `chunk.length`. */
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

  /** Copies `count` bytes from `buf` (advancing its position) into `chunk` starting at `at`, mirroring `put`. Read-only
    * buffers do not expose their backing array and are copied via an intermediate array.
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

  /** Copies `count` bytes from the start of `chunk` into `buf` (caller ensures `buf` has room). */
  def fillFrom(buf: ByteBuffer, chunk: Uint8Array, count: Int): Unit = if count > 0 then put(buf, chunk, 0, count)

  /** Copies `chunk` into `bufs` in order, filling each to its limit before advancing (caller ensures sufficient room).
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

  /** Drains `n` bytes from `bufs` in order (advancing positions) into a freshly allocated `Uint8Array` for Node. */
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

  /** Copies the first `n` bytes of `bufs` in order into a freshly allocated `Uint8Array` without advancing positions.
    */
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

  /** Advances the positions of `bufs` in order by a total of `n` bytes. */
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
