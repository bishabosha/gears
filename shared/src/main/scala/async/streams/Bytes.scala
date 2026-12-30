package gears.async.streams

import java.nio.ByteBuffer
import java.nio.charset.Charset

import language.experimental.captureChecking

/** An immutable run of bytes, as a stream carries them: what one read took, or what a stage has put together.
  *
  * Runs are joined (`++`) and cut (`take`, `drop`, `splitAt`) without copying their bytes: the pieces share the arrays
  * they came from, which no one else can reach. A run joined from very many is the exception: it is copied into one
  * array now and then (`Bytes.MaxDepth`), so that reading it stays as cheap however it was put together. Otherwise only
  * `toArray` copies, into an array that is its caller's.
  *
  * A stream cuts its bytes anywhere, so what they say, lines or values, is decoded from the stream and not from each
  * run of it: `Text.decoding` and `Text.lines` make text of a `Stream[Bytes]`, and a `ByteReader` reads by the count.
  */
sealed trait Bytes:

  /** How many bytes there are. */
  def size: Int

  /** How many joins lie between these bytes and the farthest of the arrays they are made of. */
  private[streams] def depth: Int

  final def isEmpty: Boolean = size == 0
  final def nonEmpty: Boolean = size != 0

  /** The byte at `index`. Fails with an `IndexOutOfBoundsException` outside `0 until size`. */
  final def apply(index: Int): Byte =
    if index < 0 || index >= size then throw new IndexOutOfBoundsException(s"$index of $size")
    var bytes: Bytes = this
    var i = index
    while true do
      bytes match
        case joined: Bytes.Joined =>
          if i < joined.left.size then bytes = joined.left
          else
            i -= joined.left.size
            bytes = joined.right
        case piece: Bytes.Piece => return piece.at(i)
    0 // never reached

  /** The `Int` in the four bytes from `index` on, big-endian: what `Bytes.fromInt` makes. Fails with an
    * `IndexOutOfBoundsException` if there are not four.
    */
  final def intAt(index: Int): Int =
    (this(index) & 0xff) << 24 | (this(index + 1) & 0xff) << 16 | (this(index + 2) & 0xff) << 8 |
      (this(index + 3) & 0xff)

  /** These bytes and then `that`'s. Nothing is copied, unless the result would be more than `Bytes.MaxDepth` joins
    * deep: then all of it is, into one array, which happens once in that many joins of a run built up a piece at a
    * time.
    */
  final def ++(that: Bytes): Bytes =
    if that.isEmpty then this
    else if isEmpty then that
    else
      val joined = Bytes.Joined(this, that)
      if joined.depth > Bytes.MaxDepth then joined.compact else joined

  /** The same bytes in one array. */
  private[streams] final def compact: Bytes = Bytes.wrap(toArray)

  /** The first `n` bytes, and the rest: all of them and nothing if `n` is the size or more, nothing and all of them if
    * `n` is zero or less. Nothing is copied.
    */
  final def splitAt(n: Int): (Bytes, Bytes) =
    if n <= 0 then (Bytes.empty, this)
    else if n >= size then (this, Bytes.empty)
    else
      this match
        case joined: Bytes.Joined =>
          val leftSize = joined.left.size
          if n == leftSize then (joined.left, joined.right)
          else if n < leftSize then
            val (first, rest) = joined.left.splitAt(n)
            (first, rest ++ joined.right)
          else
            val (first, rest) = joined.right.splitAt(n - leftSize)
            (joined.left ++ first, rest)
        case piece: Bytes.Piece => (piece.slice(0, n), piece.slice(n, piece.size - n))

  final def take(n: Int): Bytes = splitAt(n)._1
  final def drop(n: Int): Bytes = splitAt(n)._2

  /** Where `byte` first is, from `from` on: -1 if it is not there. */
  final def indexOf(byte: Byte, from: Int = 0): Int =
    var before = 0
    var found = -1
    foreachPiece: piece =>
      if found < 0 && from < before + piece.size then
        val at = piece.find(byte, math.max(from - before, 0))
        if at >= 0 then found = before + at
      before += piece.size
    found

  /** The bytes copied into `dest` from `destPos` on, which must have room for them. */
  final def copyToArray(dest: Array[Byte], destPos: Int = 0): Unit =
    var pos = destPos
    foreachPiece: piece =>
      piece.copyTo(dest, pos)
      pos += piece.size

  /** Puts the bytes into `dest` at its position, which must have room for them (`remaining`): from whatever arrays they
    * are in, straight into the buffer.
    */
  final def copyToBuffer(dest: ByteBuffer^): Unit = foreachPiece(_.putTo(dest))

  /** Does `f` with the bytes in a buffer, between its position and its limit: over the array they are in, where they
    * are in one, and else over one they are copied into together. `f` keeps nothing of the buffer, which under capture
    * checking it cannot, and writes nothing in it, as nothing checks: these are gears' own calls.
    */
  private[async] final def lend[A](f: ByteBuffer^ => A): A = this match
    case piece: Bytes.Piece => f(piece.buffer)
    case _                  => f(ByteBuffer.wrap(toArray))

  /** The bytes in a new array, which is its caller's. */
  final def toArray: Array[Byte] =
    val out = new Array[Byte](size)
    copyToArray(out)
    out

  /** The bytes decoded as text in `charset`. They are taken to be whole: a character cut at either end is malformed.
    * For a stream of them, cut anywhere, there is `Text.decoding`.
    */
  final def decode(charset: Charset): String = this match
    case piece: Bytes.Piece => piece.text(charset) // one array: decoded where it is
    case _                  => new String(toArray, charset)

  /** Performs `f` on each of the arrays the bytes are in, in order, without recursing: a run joined from many leans far
    * to one side.
    */
  private[streams] final def foreachPiece(f: Bytes.Piece => Unit): Unit =
    var bytes: Bytes | Null = this
    var rest: List[Bytes] = Nil
    while bytes != null do
      bytes match
        case joined: Bytes.Joined =>
          rest = joined.right :: rest
          bytes = joined.left
        case piece: Bytes.Piece =>
          f(piece)
          rest match
            case next :: more =>
              bytes = next
              rest = more
            case Nil => bytes = null

object Bytes:
  // What a run is made of, one array or several joined, is the streams' own, so that its arrays are never handed out.

  /** One stretch of one array. */
  private[streams] final class Piece(values: Array[Byte], offset: Int, val size: Int) extends Bytes:
    private[streams] def depth: Int = 0
    private[streams] def at(i: Int): Byte = values(offset + i)
    private[streams] def slice(from: Int, length: Int): Bytes = new Piece(values, offset + from, length)
    private[streams] def copyTo(dest: Array[Byte], destPos: Int): Unit =
      System.arraycopy(values, offset, dest, destPos, size)
    private[streams] def putTo(dest: ByteBuffer^): Unit = BufferBytes.put(values, offset, size, dest)
    private[streams] def buffer: ByteBuffer = ByteBuffer.wrap(values, offset, size)
    private[streams] def text(charset: Charset): String = new String(values, offset, size, charset)

    /** Where `byte` first is in the stretch, from `from` on, which is not before it: -1 if it is not there. */
    private[streams] def find(byte: Byte, from: Int): Int =
      var i = offset + from
      val end = offset + size
      while i < end && values(i) != byte do i += 1
      if i < end then i - offset else -1

  private[streams] final class Joined(val left: Bytes, val right: Bytes) extends Bytes:
    val size: Int = left.size + right.size
    private[streams] val depth: Int = math.max(left.depth, right.depth) + 1

  /** The most joins a run is made of, one within another, before it is copied into one array. A lookup, or a cut, goes
    * through no more than this many.
    */
  private[streams] inline val MaxDepth = 32

  /** No bytes. */
  val empty: Bytes = wrap(new Array[Byte](0))

  /** These bytes. The array is theirs from here on: it is not copied, and must not be written again. */
  def wrap(values: Array[Byte]): Bytes = new Piece(values, 0, values.length)

  /** The bytes between `source`'s position and its limit, copied, which leaves it at its limit. */
  def fromBuffer(source: ByteBuffer^): Bytes = wrap(BufferBytes.take(source))

  /** The four bytes of `value`, big-endian: what `intAt` reads. */
  def fromInt(value: Int): Bytes =
    wrap(Array((value >>> 24).toByte, (value >>> 16).toByte, (value >>> 8).toByte, value.toByte))

  /** `text` encoded in `charset`: what `decode` reads. */
  def encode(text: String, charset: Charset): Bytes = wrap(text.getBytes(charset))
