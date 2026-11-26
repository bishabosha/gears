package gears.async.internal

import java.lang.invoke.{MethodHandles, VarHandle}
import scala.compiletime.{constValue, summonInline}
import scala.reflect.ClassTag

// On the JVM and on Scala Native a handle is a `VarHandle`, looked up as its class is initialized and kept in a static
// final field, where the JIT of the one and the optimizer of the other (0.5.14) take it for a constant: each use is
// compiled to the atomic instruction on the field. Every method is inline, so that each use is a call of that handle.

/** Marks a handle as a static field of its class: what is taken as a constant. */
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
  *   @static private val Queued = IntField[Inbox, "queued"](_.queued, _.queued = _)
  * }}}
  *
  * The field is named, in the type, for the platforms that find it by name, and read and written, for the one that
  * cannot. A field held by a `RefField` is declared `AnyRef | Null`, whatever the handle gives it as.
  */
private[async] object Fields

private[async] opaque type IntField[C <: AnyRef, N <: String & Singleton] = VarHandle

private[async] object IntField:
  inline def apply[C <: AnyRef, N <: String & Singleton](
      inline read: C => Int,
      inline write: (C, Int) => Unit
  ): IntField[C, N] =
    val owner = summonInline[ClassTag[C]].runtimeClass
    MethodHandles.privateLookupIn(owner, MethodHandles.lookup()).findVarHandle(owner, constValue[N], classOf[Int])

  extension [C <: AnyRef, N <: String & Singleton](field: IntField[C, N])
    inline def get(owner: C): Int = field.getVolatile(owner: AnyRef)
    inline def set(owner: C, value: Int): Unit = field.setVolatile(owner: AnyRef, value)

    /** As `lazySet`: the write is not followed by the barrier a volatile one is. */
    inline def setRelease(owner: C, value: Int): Unit = field.setRelease(owner: AnyRef, value)
    inline def compareAndSet(owner: C, expected: Int, value: Int): Boolean =
      field.compareAndSet(owner: AnyRef, expected, value)
    inline def getAndSet(owner: C, value: Int): Int = field.getAndSet(owner: AnyRef, value)
    inline def getAndAdd(owner: C, delta: Int): Int = (field.getAndAdd(owner: AnyRef, delta): Int)
    inline def getAndIncrement(owner: C): Int = (field.getAndAdd(owner: AnyRef, 1): Int)
    inline def getAndDecrement(owner: C): Int = (field.getAndAdd(owner: AnyRef, -1): Int)
    inline def incrementAndGet(owner: C): Int = (field.getAndAdd(owner: AnyRef, 1): Int) + 1
    inline def decrementAndGet(owner: C): Int = (field.getAndAdd(owner: AnyRef, -1): Int) - 1

private[async] opaque type LongField[C <: AnyRef, N <: String & Singleton] = VarHandle

private[async] object LongField:
  inline def apply[C <: AnyRef, N <: String & Singleton](
      inline read: C => Long,
      inline write: (C, Long) => Unit
  ): LongField[C, N] =
    val owner = summonInline[ClassTag[C]].runtimeClass
    MethodHandles.privateLookupIn(owner, MethodHandles.lookup()).findVarHandle(owner, constValue[N], classOf[Long])

  extension [C <: AnyRef, N <: String & Singleton](field: LongField[C, N])
    inline def get(owner: C): Long = field.getVolatile(owner: AnyRef)
    inline def set(owner: C, value: Long): Unit = field.setVolatile(owner: AnyRef, value)

    /** As `lazySet`: the write is not followed by the barrier a volatile one is. */
    inline def setRelease(owner: C, value: Long): Unit = field.setRelease(owner: AnyRef, value)
    inline def compareAndSet(owner: C, expected: Long, value: Long): Boolean =
      field.compareAndSet(owner: AnyRef, expected, value)
    inline def getAndSet(owner: C, value: Long): Long = field.getAndSet(owner: AnyRef, value)
    inline def getAndAdd(owner: C, delta: Long): Long = (field.getAndAdd(owner: AnyRef, delta): Long)
    inline def getAndIncrement(owner: C): Long = (field.getAndAdd(owner: AnyRef, 1L): Long)
    inline def getAndDecrement(owner: C): Long = (field.getAndAdd(owner: AnyRef, -1L): Long)
    inline def incrementAndGet(owner: C): Long = (field.getAndAdd(owner: AnyRef, 1L): Long) + 1L
    inline def decrementAndGet(owner: C): Long = (field.getAndAdd(owner: AnyRef, -1L): Long) - 1L

private[async] opaque type BooleanField[C <: AnyRef, N <: String & Singleton] = VarHandle

private[async] object BooleanField:
  inline def apply[C <: AnyRef, N <: String & Singleton](
      inline read: C => Boolean,
      inline write: (C, Boolean) => Unit
  ): BooleanField[C, N] =
    val owner = summonInline[ClassTag[C]].runtimeClass
    MethodHandles.privateLookupIn(owner, MethodHandles.lookup()).findVarHandle(owner, constValue[N], classOf[Boolean])

  extension [C <: AnyRef, N <: String & Singleton](field: BooleanField[C, N])
    inline def get(owner: C): Boolean = field.getVolatile(owner: AnyRef)
    inline def set(owner: C, value: Boolean): Unit = field.setVolatile(owner: AnyRef, value)

    /** As `lazySet`: the write is not followed by the barrier a volatile one is. */
    inline def setRelease(owner: C, value: Boolean): Unit = field.setRelease(owner: AnyRef, value)
    inline def compareAndSet(owner: C, expected: Boolean, value: Boolean): Boolean =
      field.compareAndSet(owner: AnyRef, expected, value)
    inline def getAndSet(owner: C, value: Boolean): Boolean = field.getAndSet(owner: AnyRef, value)

private[async] opaque type RefField[C <: AnyRef, T, N <: String & Singleton] = VarHandle

private[async] object RefField:
  inline def apply[C <: AnyRef, T, N <: String & Singleton](
      inline read: C => AnyRef | Null,
      inline write: (C, AnyRef | Null) => Unit
  ): RefField[C, T, N] =
    val owner = summonInline[ClassTag[C]].runtimeClass
    MethodHandles.privateLookupIn(owner, MethodHandles.lookup()).findVarHandle(owner, constValue[N], classOf[Object])

  extension [C <: AnyRef, T, N <: String & Singleton](field: RefField[C, T, N])
    inline def get(owner: C): T = (field.getVolatile(owner: AnyRef): AnyRef).asInstanceOf[T]
    inline def set(owner: C, value: T): Unit = field.setVolatile(owner: AnyRef, value.asInstanceOf[AnyRef])
    inline def compareAndSet(owner: C, expected: T, value: T): Boolean =
      field.compareAndSet(owner: AnyRef, expected.asInstanceOf[AnyRef], value.asInstanceOf[AnyRef])
    inline def getAndSet(owner: C, value: T): T =
      (field.getAndSet(owner: AnyRef, value.asInstanceOf[AnyRef]): AnyRef).asInstanceOf[T]
