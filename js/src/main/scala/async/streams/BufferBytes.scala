package gears.async.streams

import java.nio.ByteBuffer
import scala.scalajs.js
import scala.scalajs.js.annotation.JSImport
import scala.scalajs.js.typedarray.ArrayBuffer
import scala.scalajs.js.typedarray.TypedArrayBufferOps.*
import scala.scalajs.js.typedarray.Uint8Array

/** The source of `BufferBytesGlue`, as the module's address, a `data:` URL, so that there is no file to keep beside
  * whatever links this. An address ends at a `?` or a `#`, and a `%` escapes: the source has none of them.
  */
private object BufferBytesModule:
  final val Address =
    "data:text/javascript," +
      "const scratch = new ArrayBuffer(32); const words = new DataView(scratch); const wordBytes = new Uint8Array(scratch);" +
      " const NodeBuffer = globalThis.Buffer;" +
      " export function view(memory, offset, count) { return new Uint8Array(memory, offset, count); }" +
      " export function pour(chunk, at, count, a, b, c, d, e, f, g, h) {" +
      " words.setInt32(0, a, true); words.setInt32(4, b, true); words.setInt32(8, c, true); words.setInt32(12, d, true);" +
      " words.setInt32(16, e, true); words.setInt32(20, f, true); words.setInt32(24, g, true); words.setInt32(28, h, true);" +
      " if (count === 32) chunk.set(wordBytes, at); else chunk.set(wordBytes.subarray(0, count), at); }" +
      // pairs: Node's own where there is Node, and else by way of 16-bit units, which are this machine's: every
      // machine WebAssembly runs on keeps the lower byte first
      " export function pairs(memory, offset, count) { const even = count - (count & 1);" +
      " if (NodeBuffer) return NodeBuffer.from(memory, offset, even).ucs2Slice(0, even);" +
      " let bytes = new Uint8Array(memory, offset, even); if (bytes.byteOffset & 1) bytes = bytes.slice();" +
      " const units = new Uint16Array(bytes.buffer, bytes.byteOffset, even >> 1); let text = '';" +
      " for (let i = 0; i < units.length; i += 8192) text += String.fromCharCode.apply(null, units.subarray(i, i + 8192));" +
      " return text; }" +
      " export function byteAt(memory, index) { return new Uint8Array(memory, index, 1)[0]; }" +
      " export function copy(memory, offset, count) { return new Uint8Array(memory, offset, count).slice(); }" +
      " export function make(count) { return new Uint8Array(count); }"

@js.native
@JSImport(BufferBytesModule.Address, JSImport.Namespace)
private object BufferBytesGlue extends js.Object:

  /** `count` bytes of `memory` from `offset`, as an array of JavaScript's over them. */
  def view(memory: ArrayBuffer, offset: Int, count: Int): Uint8Array = js.native

  /** Writes the first `count` bytes, at most 32, of the eight words into `chunk` at `at`: a word's lowest byte first.
    */
  def pour(chunk: Uint8Array, at: Int, count: Int, a: Int, b: Int, c: Int, d: Int, e: Int, f: Int, g: Int, h: Int)
      : Unit = js.native

  /** `count` bytes of `memory` from `offset`, two to a character, the first the lower: all but the last of an odd
    * count.
    */
  def pairs(memory: ArrayBuffer, offset: Int, count: Int): String = js.native

  def byteAt(memory: ArrayBuffer, index: Int): Int = js.native

  /** A copy of `count` bytes of `memory` from `offset`, with memory of its own. */
  def copy(memory: ArrayBuffer, offset: Int, count: Int): Uint8Array = js.native

  def make(count: Int): Uint8Array = js.native

/** Bytes between arrays and buffers, as the platform moves them best. Here an array is WebAssembly's and a direct
  * buffer is memory of JavaScript's: neither side reaches the other's, and a call across costs more than the byte it
  * would carry, which is what a buffer's own `get` and `put` of an array pay, byte by byte. So the bytes cross many at
  * a call, each way the way that measured fastest (Node 26, 16 KiB at a time):
  *
  *   - to a buffer, 32 at a call, as eight words that JavaScript writes into its memory: 1.0 ns a byte, where an array
  *     converted to a typed array took 5.0;
  *   - from a buffer, all at one call, as a string whose every character is two of the bytes, which WebAssembly reads
  *     without leaving: 0.8 ns a byte, where a typed array converted to an array took 11.6.
  *
  * A buffer that is not memory of JavaScript's, one on the heap, is an array already, and is copied as its own methods
  * copy it.
  */
private[async] object BufferBytes:

  private inline def word(bytes: Array[Byte], at: Int): Int =
    (bytes(at) & 0xff) | ((bytes(at + 1) & 0xff) << 8) | ((bytes(at + 2) & 0xff) << 16) | (bytes(at + 3) << 24)

  /** At most four bytes from `at`, short of `end`, as a word. */
  private def part(bytes: Array[Byte], at: Int, end: Int): Int =
    var value = 0
    var i = math.min(end, at + 4) - 1
    while i >= at do
      value = (value << 8) | (bytes(i) & 0xff)
      i -= 1
    value

  /** Copies `count` bytes of `memory`, from `offset`, into `into` at `at`. */
  def copyInto(memory: ArrayBuffer, offset: Int, count: Int, into: Array[Byte], at: Int): Unit =
    if at < 0 || count < 0 || at + count > into.length then throw new IndexOutOfBoundsException
    val pairs = BufferBytesGlue.pairs(memory, offset, count)
    val half = count >> 1
    var i = 0
    while i < half do
      val pair = pairs.charAt(i).toInt
      into(at + 2 * i) = pair.toByte
      into(at + 2 * i + 1) = (pair >>> 8).toByte
      i += 1
    if (count & 1) != 0 then into(at + count - 1) = BufferBytesGlue.byteAt(memory, offset + count - 1).toByte

  /** `count` bytes of `memory`, from `offset`, as an array. */
  def take(memory: ArrayBuffer, offset: Int, count: Int): Array[Byte] =
    val values = new Array[Byte](count)
    copyInto(memory, offset, count, values, 0)
    values

  /** The bytes of a chunk of JavaScript's, as an array. */
  def take(chunk: Uint8Array): Array[Byte] = take(chunk.buffer, chunk.byteOffset, chunk.length)

  /** The bytes between `source`'s position and its limit, copied, which leaves it at its limit. */
  def take(source: ByteBuffer): Array[Byte] =
    if source.hasArrayBuffer() then
      val count = source.remaining()
      val values = take(source.arrayBuffer(), source.arrayBufferOffset() + source.position(), count)
      source.position(source.limit())
      values
    else
      val values = new Array[Byte](source.remaining())
      source.get(values)
      values

  /** Takes `count` bytes from `source` at its position, which they advance, into `into` at `at`. */
  def get(source: ByteBuffer, into: Array[Byte], at: Int, count: Int): Unit =
    if source.hasArrayBuffer() then
      if count > source.remaining() then throw new java.nio.BufferUnderflowException
      val position = source.position()
      copyInto(source.arrayBuffer(), source.arrayBufferOffset() + position, count, into, at)
      source.position(position + count)
    else source.get(into, at, count): Unit

  /** Copies `size` bytes of `values`, from `offset`, into `chunk` at `at`. */
  def put(values: Array[Byte], offset: Int, size: Int, chunk: Uint8Array, at: Int): Unit =
    val end = offset + size
    var i = offset
    var to = at
    while end - i >= 32 do
      BufferBytesGlue.pour(
        chunk,
        to,
        32,
        word(values, i),
        word(values, i + 4),
        word(values, i + 8),
        word(values, i + 12),
        word(values, i + 16),
        word(values, i + 20),
        word(values, i + 24),
        word(values, i + 28)
      )
      i += 32
      to += 32
    if i < end then
      BufferBytesGlue.pour(
        chunk,
        to,
        end - i,
        part(values, i, end),
        part(values, i + 4, end),
        part(values, i + 8, end),
        part(values, i + 12, end),
        part(values, i + 16, end),
        part(values, i + 20, end),
        part(values, i + 24, end),
        part(values, i + 28, end)
      )

  /** Puts `size` bytes of `values`, from `offset`, into `dest` at its position, which has room for them. */
  def put(values: Array[Byte], offset: Int, size: Int, dest: ByteBuffer): Unit =
    if dest.hasArrayBuffer() && !dest.isReadOnly() then
      if size > dest.remaining() then throw new java.nio.BufferOverflowException
      val position = dest.position()
      if size > 0 then
        val chunk = BufferBytesGlue.view(dest.arrayBuffer(), dest.arrayBufferOffset() + position, size)
        put(values, offset, size, chunk, 0)
      dest.position(position + size)
    else dest.put(values, offset, size): Unit

  /** A copy of `size` bytes of `values`, from `offset`, as a chunk of JavaScript's with memory of its own. */
  def chunkOf(values: Array[Byte], offset: Int, size: Int): Uint8Array =
    val chunk = BufferBytesGlue.make(size)
    put(values, offset, size, chunk, 0)
    chunk

  /** A copy of the bytes between `source`'s position and its limit, which leaves it at its limit, as a chunk of
    * JavaScript's with memory of its own: copied there as a block, where the buffer is memory of JavaScript's too.
    */
  def chunkOf(source: ByteBuffer): Uint8Array =
    val count = source.remaining()
    if source.hasArrayBuffer() then
      val chunk = BufferBytesGlue.copy(source.arrayBuffer(), source.arrayBufferOffset() + source.position(), count)
      source.position(source.limit())
      chunk
    else if source.hasArray() then
      val chunk = chunkOf(source.array(), source.arrayOffset() + source.position(), count)
      source.position(source.limit())
      chunk
    else
      val values = new Array[Byte](count)
      source.get(values)
      chunkOf(values, 0, count)
