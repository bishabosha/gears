package gears.async.internal

import java.lang.invoke.VarHandle

// On Scala Native a handle is a `VarHandle`, which its compiler makes of a lookup whose class, name and type are all
// literals where it is written: a macro writes it (`FieldMacros`). The methods are not inline: a call of a `VarHandle`
// in an inline method does not compile in a project that also defines a macro, and the optimizer inlines them.

/** Marks a handle as a static field of its class. */
private[async] type static = scala.annotation.static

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
  *   @static private val Queued = IntField[Inbox]("queued")(_.queued, _.queued = _)
  * }}}
  *
  * The field is named, for the platforms that look it up, and read and written, for the one that cannot. A field held
  * by a `RefField` is declared `AnyRef | Null`, whatever the handle gives it as.
  */
private[async] object Fields

private[async] opaque type IntField[C <: AnyRef] = VarHandle

private[async] object IntField:
  inline def apply[C <: AnyRef](inline name: String)(
      inline read: C => Int,
      inline write: (C, Int) => Unit
  ): IntField[C] = ${ FieldMacros.int[C]('name) }

  extension [C <: AnyRef](field: IntField[C])
    def get(owner: C): Int = field.getVolatile(owner: AnyRef)
    def set(owner: C, value: Int): Unit = field.setVolatile(owner: AnyRef, value)

    /** As `lazySet`: the write is not followed by the barrier a volatile one is. */
    def setRelease(owner: C, value: Int): Unit = field.setRelease(owner: AnyRef, value)
    def compareAndSet(owner: C, expected: Int, value: Int): Boolean =
      field.compareAndSet(owner: AnyRef, expected, value)
    def getAndSet(owner: C, value: Int): Int = field.getAndSet(owner: AnyRef, value)
    def getAndAdd(owner: C, delta: Int): Int = (field.getAndAdd(owner: AnyRef, delta): Int)
    def getAndIncrement(owner: C): Int = (field.getAndAdd(owner: AnyRef, 1): Int)
    def getAndDecrement(owner: C): Int = (field.getAndAdd(owner: AnyRef, -1): Int)
    def incrementAndGet(owner: C): Int = (field.getAndAdd(owner: AnyRef, 1): Int) + 1
    def decrementAndGet(owner: C): Int = (field.getAndAdd(owner: AnyRef, -1): Int) - 1

private[async] opaque type LongField[C <: AnyRef] = VarHandle

private[async] object LongField:
  inline def apply[C <: AnyRef](inline name: String)(
      inline read: C => Long,
      inline write: (C, Long) => Unit
  ): LongField[C] = ${ FieldMacros.long[C]('name) }

  extension [C <: AnyRef](field: LongField[C])
    def get(owner: C): Long = field.getVolatile(owner: AnyRef)
    def set(owner: C, value: Long): Unit = field.setVolatile(owner: AnyRef, value)

    /** As `lazySet`: the write is not followed by the barrier a volatile one is. */
    def setRelease(owner: C, value: Long): Unit = field.setRelease(owner: AnyRef, value)
    def compareAndSet(owner: C, expected: Long, value: Long): Boolean =
      field.compareAndSet(owner: AnyRef, expected, value)
    def getAndSet(owner: C, value: Long): Long = field.getAndSet(owner: AnyRef, value)
    def getAndAdd(owner: C, delta: Long): Long = (field.getAndAdd(owner: AnyRef, delta): Long)
    def getAndIncrement(owner: C): Long = (field.getAndAdd(owner: AnyRef, 1L): Long)
    def getAndDecrement(owner: C): Long = (field.getAndAdd(owner: AnyRef, -1L): Long)
    def incrementAndGet(owner: C): Long = (field.getAndAdd(owner: AnyRef, 1L): Long) + 1L
    def decrementAndGet(owner: C): Long = (field.getAndAdd(owner: AnyRef, -1L): Long) - 1L

private[async] opaque type BooleanField[C <: AnyRef] = VarHandle

private[async] object BooleanField:
  inline def apply[C <: AnyRef](inline name: String)(
      inline read: C => Boolean,
      inline write: (C, Boolean) => Unit
  ): BooleanField[C] = ${ FieldMacros.boolean[C]('name) }

  extension [C <: AnyRef](field: BooleanField[C])
    def get(owner: C): Boolean = field.getVolatile(owner: AnyRef)
    def set(owner: C, value: Boolean): Unit = field.setVolatile(owner: AnyRef, value)

    /** As `lazySet`: the write is not followed by the barrier a volatile one is. */
    def setRelease(owner: C, value: Boolean): Unit = field.setRelease(owner: AnyRef, value)
    def compareAndSet(owner: C, expected: Boolean, value: Boolean): Boolean =
      field.compareAndSet(owner: AnyRef, expected, value)
    def getAndSet(owner: C, value: Boolean): Boolean = field.getAndSet(owner: AnyRef, value)

private[async] opaque type RefField[C <: AnyRef, T] = VarHandle

private[async] object RefField:
  inline def apply[C <: AnyRef, T](inline name: String)(
      inline read: C => AnyRef | Null,
      inline write: (C, AnyRef | Null) => Unit
  ): RefField[C, T] = ${ FieldMacros.ref[C]('name) }

  extension [C <: AnyRef, T](field: RefField[C, T])
    def get(owner: C): T = (field.getVolatile(owner: AnyRef): AnyRef).asInstanceOf[T]
    def set(owner: C, value: T): Unit = field.setVolatile(owner: AnyRef, value.asInstanceOf[AnyRef])
    def compareAndSet(owner: C, expected: T, value: T): Boolean =
      field.compareAndSet(owner: AnyRef, expected.asInstanceOf[AnyRef], value.asInstanceOf[AnyRef])
    def getAndSet(owner: C, value: T): T =
      (field.getAndSet(owner: AnyRef, value.asInstanceOf[AnyRef]): AnyRef).asInstanceOf[T]
