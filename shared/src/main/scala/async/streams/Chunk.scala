package gears.async.streams

import java.nio.ByteBuffer
import java.nio.charset.Charset
import scala.reflect.ClassTag

/** An immutable run of elements, as a stream carries them: what one read took, or what a stage has put together.
  *
  * Chunks are joined (`++`) and cut (`take`, `drop`, `splitAt`) without copying their elements: the pieces share the
  * arrays they came from, which no one else can reach. Only `toArray` copies, into an array that is its caller's.
  */
sealed trait Chunk[+A]:

  /** How many elements the chunk holds. */
  def size: Int

  final def isEmpty: Boolean = size == 0
  final def nonEmpty: Boolean = size != 0

  /** The element at `index`. Fails with an `IndexOutOfBoundsException` outside `0 until size`. */
  final def apply(index: Int): A =
    if index < 0 || index >= size then throw new IndexOutOfBoundsException(s"$index of $size")
    var chunk: Chunk[A] = this
    var i = index
    var found = false
    var result: Any = null
    while !found do
      chunk match
        case conc: Chunk.Conc[A @unchecked] =>
          if i < conc.left.size then chunk = conc.left
          else
            i -= conc.left.size
            chunk = conc.right
        case leaf: Chunk.Leaf[A @unchecked] =>
          result = leaf.at(i)
          found = true
    result.asInstanceOf[A]

  /** This chunk's elements and then `that`'s. Nothing is copied. */
  final def ++[B >: A](that: Chunk[B]): Chunk[B] =
    if that.isEmpty then this
    else if isEmpty then that
    else Chunk.Conc(this, that)

  /** The first `n` elements, and the rest: all of it and nothing if `n` is the size or more, nothing and all of it if
    * `n` is zero or less. Nothing is copied.
    */
  final def splitAt(n: Int): (Chunk[A], Chunk[A]) =
    if n <= 0 then (Chunk.empty, this)
    else if n >= size then (this, Chunk.empty)
    else
      this match
        case conc: Chunk.Conc[A @unchecked] =>
          val leftSize = conc.left.size
          if n == leftSize then (conc.left, conc.right)
          else if n < leftSize then
            val (first, rest) = conc.left.splitAt(n)
            (first, rest ++ conc.right)
          else
            val (first, rest) = conc.right.splitAt(n - leftSize)
            (conc.left ++ first, rest)
        case leaf: Chunk.Leaf[A @unchecked] => (leaf.slice(0, n), leaf.slice(n, leaf.size - n))

  final def take(n: Int): Chunk[A] = splitAt(n)._1
  final def drop(n: Int): Chunk[A] = splitAt(n)._2

  /** Performs `f` on each element, in order. */
  final def foreach(f: A => Unit): Unit =
    foreachLeaf: leaf =>
      var i = 0
      while i < leaf.size do
        f(leaf.at(i))
        i += 1

  /** The elements copied into `dest` from `destPos` on, which must have room for them. */
  final def copyToArray[B >: A](dest: Array[B], destPos: Int = 0): Unit =
    var pos = destPos
    foreachLeaf: leaf =>
      leaf.copyTo(dest, pos)
      pos += leaf.size

  /** The elements in a new array, which is its caller's. */
  final def toArray[B >: A: ClassTag]: Array[B] =
    val out = new Array[B](size)
    copyToArray(out, 0)
    out

  /** A chunk of what `f` makes of each element: of bytes, kept as bytes are, if that is what it makes. */
  final def map[B: ClassTag](f: A => B): Chunk[B] =
    val out = new Array[B](size)
    var i = 0
    foreach: x =>
      out(i) = f(x)
      i += 1
    Chunk.wrap(out)

  /** Performs `f` on each of the arrays the chunk is made of, in order, without recursing: a chunk joined from many
    * leans far to one side.
    */
  private[streams] final def foreachLeaf(f: Chunk.Leaf[A] => Unit): Unit =
    var chunk: Chunk[A] | Null = this
    var rest: List[Chunk[A]] = Nil
    while chunk != null do
      chunk match
        case conc: Chunk.Conc[A @unchecked] =>
          rest = conc.right :: rest
          chunk = conc.left
        case leaf: Chunk.Leaf[A @unchecked] =>
          f(leaf)
          rest match
            case next :: more =>
              chunk = next
              rest = more
            case Nil => chunk = null

object Chunk:
  // A chunk is made by the constructors below and used through `Chunk`'s operations: what it is made of, one array or
  // several joined, is the streams' own, so that its arrays are never handed out. What is particular to one kind of
  // element or one use of it has a namespace of its own: `ByteChunk`, `Text`, `Binary`.

  /** A chunk that is one stretch of one array. */
  private[streams] sealed trait Leaf[+A] extends Chunk[A]:
    private[streams] def at(i: Int): A
    private[streams] def slice(from: Int, length: Int): Chunk[A]
    private[streams] def copyTo[B >: A](dest: Array[B], destPos: Int): Unit

  private[streams] final class Conc[A](val left: Chunk[A], val right: Chunk[A])
      extends Chunk[A]:
    val size: Int = left.size + right.size

  /** A chunk of bytes. */
  private[streams] final class Bytes(values: Array[Byte], offset: Int, val size: Int) extends Leaf[Byte]:

    private[streams] def at(i: Int): Byte = values(offset + i)
    private[streams] def slice(from: Int, length: Int): Chunk[Byte] = new Bytes(values, offset + from, length)
    private[streams] def copyTo[B >: Byte](dest: Array[B], destPos: Int): Unit =
      Array.copy(values, offset, dest, destPos, size)
    private[streams] def decode(charset: Charset): String = new String(values, offset, size, charset)
    private[streams] def putTo(dest: ByteBuffer): Unit = dest.put(values, offset, size)

  private[streams] final class Spec[A](values: Array[A], offset: Int, val size: Int) extends Leaf[A]:
    private[streams] def at(i: Int): A = values(offset + i)
    private[streams] def slice(from: Int, length: Int): Chunk[A] = new Spec(values, offset + from, length)
    private[streams] def copyTo[B >: A](dest: Array[B], destPos: Int): Unit =
      Array.copy(values, offset, dest, destPos, size)

  private object Empty extends Leaf[Nothing]:
    val size: Int = 0
    private[streams] def at(i: Int): Nothing = throw new IndexOutOfBoundsException(i.toString)
    private[streams] def slice(from: Int, length: Int): Chunk[Nothing] = this
    private[streams] def copyTo[B](dest: Array[B], destPos: Int): Unit = ()

  /** The chunk of no elements. */
  def empty[A]: Chunk[A] = Empty

  /** A chunk of these elements, copied. */
  def apply[A: ClassTag](xs: A*): Chunk[A] = wrap(xs.toArray)

  /** A chunk of this array, which is the chunk's from here on. */
  private[streams] def wrap[A](values: Array[A]): Chunk[A] = values match
    case bytes: Array[Byte] => new Bytes(bytes, 0, bytes.length).asInstanceOf[Chunk[A]]
    case _                  => new Spec(values, 0, values.length)
