package gears.async.tls

import gears.async.streams.ByteChunk
import gears.async.streams.Chunk

import scala.scalajs.js
import scala.scalajs.js.annotation.JSImport
import scala.scalajs.js.typedarray.Uint8Array

/** The source of `NodeBytesGlue`, as the module's address, a `data:` URL, so that there is no file to keep beside
  * whatever links this. An address ends at a `?` or a `#`, and a `%` escapes: the source has none of them.
  */
private object NodeBytesModule:
  final val Address =
    "data:text/javascript," +
      "const scratch = new ArrayBuffer(32); const words = new DataView(scratch); const wordBytes = new Uint8Array(scratch);" +
      " export function pour(chunk, at, count, a, b, c, d, e, f, g, h) {" +
      " words.setInt32(0, a, true); words.setInt32(4, b, true); words.setInt32(8, c, true); words.setInt32(12, d, true);" +
      " words.setInt32(16, e, true); words.setInt32(20, f, true); words.setInt32(24, g, true); words.setInt32(28, h, true);" +
      " if (count === 32) chunk.set(wordBytes, at); else chunk.set(wordBytes.subarray(0, count), at); }" +
      " export function allocate(n) { return Buffer.allocUnsafe(n); }" +
      " export function pairs(chunk) {" +
      " return Buffer.from(chunk.buffer, chunk.byteOffset, chunk.length).ucs2Slice(0, chunk.length - (chunk.length & 1)); }" +
      " export function last(chunk) { return chunk[chunk.length - 1]; }"

@js.native
@JSImport(NodeBytesModule.Address, JSImport.Namespace)
private object NodeBytesGlue extends js.Object:

  /** Writes the first `count` bytes, at most 32, of the eight words into `chunk` at `at`: a word's lowest byte first.
    */
  def pour(chunk: Uint8Array, at: Int, count: Int, a: Int, b: Int, c: Int, d: Int, e: Int, f: Int, g: Int, h: Int)
      : Unit = js.native

  /** A chunk of `n` bytes for Node to keep, not zeroed. */
  def allocate(n: Int): Uint8Array = js.native

  /** The bytes of `chunk`, two to a character, the first the lower: all of them but the last of an odd count. */
  def pairs(chunk: Uint8Array): String = js.native

  /** The last byte of `chunk`. */
  def last(chunk: Uint8Array): Int = js.native

/** Bytes between chunks of ours, which are arrays of WebAssembly's, and chunks of Node's, which are memory of
  * JavaScript's: neither side reaches the other's, and a call across costs more than the byte it would carry. So the
  * bytes cross many at a call, each way the way that measured fastest (Node 26, a 16 KiB chunk):
  *
  *   - to Node, 32 at a call, as eight words that JavaScript writes into the chunk: 1.0 ns a byte, where an array
  *     converted to a typed array, which crosses byte by byte, took 5.0;
  *   - from Node, the whole chunk at one call, as a string whose every character is two of its bytes, which WebAssembly
  *     reads without leaving: 0.8 ns a byte, where a typed array converted to an array took 11.6, and the bytes handed
  *     over 32 at a call, as words, 6.5.
  */
private[tls] object NodeBytes:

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

  /** A copy of `bytes` as a chunk for Node to keep. */
  def buffer(bytes: Chunk[Byte]): Uint8Array =
    val array = bytes.toArray
    val size = array.length
    val chunk = NodeBytesGlue.allocate(size)
    var i = 0
    while size - i >= 32 do
      NodeBytesGlue.pour(
        chunk,
        i,
        32,
        word(array, i),
        word(array, i + 4),
        word(array, i + 8),
        word(array, i + 12),
        word(array, i + 16),
        word(array, i + 20),
        word(array, i + 24),
        word(array, i + 28)
      )
      i += 32
    if i < size then
      NodeBytesGlue.pour(
        chunk,
        i,
        size - i,
        part(array, i, size),
        part(array, i + 4, size),
        part(array, i + 8, size),
        part(array, i + 12, size),
        part(array, i + 16, size),
        part(array, i + 20, size),
        part(array, i + 24, size),
        part(array, i + 28, size)
      )
    chunk

  /** A copy of a chunk of Node's. */
  def chunk(bytes: Uint8Array): Chunk[Byte] =
    val size = bytes.length
    val array = new Array[Byte](size)
    val pairs = NodeBytesGlue.pairs(bytes)
    val count = size >> 1
    var i = 0
    while i < count do
      val pair = pairs.charAt(i).toInt
      array(2 * i) = pair.toByte
      array(2 * i + 1) = (pair >>> 8).toByte
      i += 1
    if (size & 1) != 0 then array(size - 1) = NodeBytesGlue.last(bytes).toByte
    ByteChunk.wrap(array)
