package gears.async.internal

import scala.annotation.nowarn

// Scala.js has no `VarHandle`, and one thread: a handle is an object that reads and writes the field as its class
// would, and what is atomic elsewhere is here a read and a write.

/** Marks a handle as a static field of its class, where that is of use: nothing here. */
private[async] final class static extends scala.annotation.StaticAnnotation

/** Handles on the fields a class changes atomically, so that the field is in the object itself and not in an
  * `AtomicInteger` or the like beside it: one handle for a field of every instance, kept `@static` in the class's
  * companion.
  *
  * {{{
  * final class Inbox:
  *   @volatile private var queued: Int = 0
  *   def add(): Int = Inbox.Queued.getAndIncrement(this)
  *
  * object Inbox:
  *   @static private val Queued = IntField[Inbox, "queued"](_.queued, _.queued = _)
  * }}}
  *
  * The field is named, in the type, for the platforms that find it by name, and read and written, for the one that
  * cannot. A field held by a `RefField` is declared `AnyRef | Null`, whatever the handle gives it as.
  */
private[async] object Fields

private[async] abstract class IntField[C <: AnyRef, N <: String & Singleton]:
  def get(owner: C): Int
  def set(owner: C, value: Int): Unit
  inline def setRelease(owner: C, value: Int): Unit = set(owner, value)
  inline def compareAndSet(owner: C, expected: Int, value: Int): Boolean =
    if get(owner) == expected then
      set(owner, value)
      true
    else false
  inline def getAndSet(owner: C, value: Int): Int =
    val before = get(owner)
    set(owner, value)
    before
  inline def getAndAdd(owner: C, delta: Int): Int =
    val before = get(owner)
    set(owner, before + delta)
    before
  inline def getAndIncrement(owner: C): Int = getAndAdd(owner, 1)
  inline def getAndDecrement(owner: C): Int = getAndAdd(owner, -1)
  inline def incrementAndGet(owner: C): Int = getAndAdd(owner, 1) + 1
  inline def decrementAndGet(owner: C): Int = getAndAdd(owner, -1) - 1

private[async] object IntField:
  @nowarn("msg=anonymous class definition will be duplicated")
  inline def apply[C <: AnyRef, N <: String & Singleton](
      inline read: C => Int,
      inline write: (C, Int) => Unit
  ): IntField[C, N] =
    new IntField[C, N]:
      def get(owner: C): Int = read(owner)
      def set(owner: C, value: Int): Unit = write(owner, value)

private[async] abstract class LongField[C <: AnyRef, N <: String & Singleton]:
  def get(owner: C): Long
  def set(owner: C, value: Long): Unit
  inline def setRelease(owner: C, value: Long): Unit = set(owner, value)
  inline def compareAndSet(owner: C, expected: Long, value: Long): Boolean =
    if get(owner) == expected then
      set(owner, value)
      true
    else false
  inline def getAndSet(owner: C, value: Long): Long =
    val before = get(owner)
    set(owner, value)
    before
  inline def getAndAdd(owner: C, delta: Long): Long =
    val before = get(owner)
    set(owner, before + delta)
    before
  inline def getAndIncrement(owner: C): Long = getAndAdd(owner, 1L)
  inline def getAndDecrement(owner: C): Long = getAndAdd(owner, -1L)
  inline def incrementAndGet(owner: C): Long = getAndAdd(owner, 1L) + 1L
  inline def decrementAndGet(owner: C): Long = getAndAdd(owner, -1L) - 1L

private[async] object LongField:
  @nowarn("msg=anonymous class definition will be duplicated")
  inline def apply[C <: AnyRef, N <: String & Singleton](
      inline read: C => Long,
      inline write: (C, Long) => Unit
  ): LongField[C, N] =
    new LongField[C, N]:
      def get(owner: C): Long = read(owner)
      def set(owner: C, value: Long): Unit = write(owner, value)

private[async] abstract class BooleanField[C <: AnyRef, N <: String & Singleton]:
  def get(owner: C): Boolean
  def set(owner: C, value: Boolean): Unit
  inline def setRelease(owner: C, value: Boolean): Unit = set(owner, value)
  inline def compareAndSet(owner: C, expected: Boolean, value: Boolean): Boolean =
    if get(owner) == expected then
      set(owner, value)
      true
    else false
  inline def getAndSet(owner: C, value: Boolean): Boolean =
    val before = get(owner)
    set(owner, value)
    before

private[async] object BooleanField:
  @nowarn("msg=anonymous class definition will be duplicated")
  inline def apply[C <: AnyRef, N <: String & Singleton](
      inline read: C => Boolean,
      inline write: (C, Boolean) => Unit
  ): BooleanField[C, N] =
    new BooleanField[C, N]:
      def get(owner: C): Boolean = read(owner)
      def set(owner: C, value: Boolean): Unit = write(owner, value)

private[async] abstract class RefField[C <: AnyRef, T, N <: String & Singleton]:
  protected def read(owner: C): AnyRef | Null
  protected def write(owner: C, value: AnyRef | Null): Unit
  inline def get(owner: C): T = read(owner).asInstanceOf[T]
  inline def set(owner: C, value: T): Unit = write(owner, value.asInstanceOf[AnyRef | Null])
  inline def compareAndSet(owner: C, expected: T, value: T): Boolean =
    if read(owner) eq expected.asInstanceOf[AnyRef | Null] then
      write(owner, value.asInstanceOf[AnyRef | Null])
      true
    else false
  inline def getAndSet(owner: C, value: T): T =
    val before = read(owner)
    write(owner, value.asInstanceOf[AnyRef | Null])
    before.asInstanceOf[T]

private[async] object RefField:
  @nowarn("msg=anonymous class definition will be duplicated")
  inline def apply[C <: AnyRef, T, N <: String & Singleton](
      inline reader: C => AnyRef | Null,
      inline writer: (C, AnyRef | Null) => Unit
  ): RefField[C, T, N] =
    new RefField[C, T, N]:
      protected def read(owner: C): AnyRef | Null = reader(owner)
      protected def write(owner: C, value: AnyRef | Null): Unit = writer(owner, value)
