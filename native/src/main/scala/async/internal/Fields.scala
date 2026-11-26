package gears.async.internal

import scala.compiletime.constValue
import scala.scalanative.libc.stdatomic.memory_order.memory_order_release
import scala.scalanative.libc.stdatomic.{AtomicBool, AtomicInt, AtomicLongLong, AtomicRef}
import scala.scalanative.runtime.{Intrinsics, fromRawPtr}

// On Scala Native a handle is nothing at run time: the field's name is in the handle's type, and each use is the
// atomic instruction on the field's address, which the compiler finds by that name (`classFieldRawPtr`), as its own
// library's atomic classes do on theirs. A `VarHandle` is a look-up and several calls for each use here (0.5.13).
//
// Each use is a call of a method of its own (`op`), not the instruction written into the method that uses it: the
// optimizer takes the `Ptr` made of the address out of a method that small, and then puts the method where it is
// called, but written straight into a larger method the `Ptr` is allocated at every use.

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
  *   @static private val Queued = IntField[Inbox, "queued"](_.queued, _.queued = _)
  * }}}
  *
  * The field is named, in the type, for the platforms that find it by name, and read and written, for the one that
  * cannot. A field held by a `RefField` is declared `AnyRef | Null`, whatever the handle gives it as.
  */
private[async] object Fields

private[async] final class IntField[C <: AnyRef, N <: String & Singleton] private ()

private[async] object IntField:
  inline def apply[C <: AnyRef, N <: String & Singleton](
      inline read: C => Int,
      inline write: (C, Int) => Unit
  ): IntField[C, N] = null.asInstanceOf[IntField[C, N]]

  extension [C <: AnyRef, N <: String & Singleton](field: IntField[C, N])
    private inline def atomic(owner: C): AtomicInt =
      new AtomicInt(fromRawPtr(Intrinsics.classFieldRawPtr(owner, constValue[N])))
    inline def get(owner: C): Int =
      def op(owner: C): Int = atomic(owner).load()
      op(owner)
    inline def set(owner: C, value: Int): Unit =
      def op(owner: C, value: Int): Unit = atomic(owner).store(value)
      op(owner, value)

    /** As `lazySet`: the write is not followed by the barrier a volatile one is. */
    inline def setRelease(owner: C, value: Int): Unit =
      def op(owner: C, value: Int): Unit = atomic(owner).store(value, memory_order_release)
      op(owner, value)
    inline def compareAndSet(owner: C, expected: Int, value: Int): Boolean =
      def op(owner: C, expected: Int, value: Int): Boolean = atomic(owner).compareExchangeStrong(expected, value)
      op(owner, expected, value)
    inline def getAndSet(owner: C, value: Int): Int =
      def op(owner: C, value: Int): Int = atomic(owner).exchange(value)
      op(owner, value)
    inline def getAndAdd(owner: C, delta: Int): Int =
      def op(owner: C, delta: Int): Int = atomic(owner).fetchAdd(delta)
      op(owner, delta)
    inline def getAndIncrement(owner: C): Int =
      def op(owner: C): Int = atomic(owner).fetchAdd(1)
      op(owner)
    inline def getAndDecrement(owner: C): Int =
      def op(owner: C): Int = atomic(owner).fetchAdd(-1)
      op(owner)
    inline def incrementAndGet(owner: C): Int =
      def op(owner: C): Int = atomic(owner).fetchAdd(1) + 1
      op(owner)
    inline def decrementAndGet(owner: C): Int =
      def op(owner: C): Int = atomic(owner).fetchAdd(-1) - 1
      op(owner)

private[async] final class LongField[C <: AnyRef, N <: String & Singleton] private ()

private[async] object LongField:
  inline def apply[C <: AnyRef, N <: String & Singleton](
      inline read: C => Long,
      inline write: (C, Long) => Unit
  ): LongField[C, N] = null.asInstanceOf[LongField[C, N]]

  extension [C <: AnyRef, N <: String & Singleton](field: LongField[C, N])
    private inline def atomic(owner: C): AtomicLongLong =
      new AtomicLongLong(fromRawPtr(Intrinsics.classFieldRawPtr(owner, constValue[N])))
    inline def get(owner: C): Long =
      def op(owner: C): Long = atomic(owner).load()
      op(owner)
    inline def set(owner: C, value: Long): Unit =
      def op(owner: C, value: Long): Unit = atomic(owner).store(value)
      op(owner, value)

    /** As `lazySet`: the write is not followed by the barrier a volatile one is. */
    inline def setRelease(owner: C, value: Long): Unit =
      def op(owner: C, value: Long): Unit = atomic(owner).store(value, memory_order_release)
      op(owner, value)
    inline def compareAndSet(owner: C, expected: Long, value: Long): Boolean =
      def op(owner: C, expected: Long, value: Long): Boolean = atomic(owner).compareExchangeStrong(expected, value)
      op(owner, expected, value)
    inline def getAndSet(owner: C, value: Long): Long =
      def op(owner: C, value: Long): Long = atomic(owner).exchange(value)
      op(owner, value)
    inline def getAndAdd(owner: C, delta: Long): Long =
      def op(owner: C, delta: Long): Long = atomic(owner).fetchAdd(delta)
      op(owner, delta)
    inline def getAndIncrement(owner: C): Long =
      def op(owner: C): Long = atomic(owner).fetchAdd(1L)
      op(owner)
    inline def getAndDecrement(owner: C): Long =
      def op(owner: C): Long = atomic(owner).fetchAdd(-1L)
      op(owner)
    inline def incrementAndGet(owner: C): Long =
      def op(owner: C): Long = atomic(owner).fetchAdd(1L) + 1L
      op(owner)
    inline def decrementAndGet(owner: C): Long =
      def op(owner: C): Long = atomic(owner).fetchAdd(-1L) - 1L
      op(owner)

private[async] final class BooleanField[C <: AnyRef, N <: String & Singleton] private ()

private[async] object BooleanField:
  inline def apply[C <: AnyRef, N <: String & Singleton](
      inline read: C => Boolean,
      inline write: (C, Boolean) => Unit
  ): BooleanField[C, N] = null.asInstanceOf[BooleanField[C, N]]

  extension [C <: AnyRef, N <: String & Singleton](field: BooleanField[C, N])
    private inline def atomic(owner: C): AtomicBool =
      new AtomicBool(fromRawPtr(Intrinsics.classFieldRawPtr(owner, constValue[N])))
    inline def get(owner: C): Boolean =
      def op(owner: C): Boolean = atomic(owner).load()
      op(owner)
    inline def set(owner: C, value: Boolean): Unit =
      def op(owner: C, value: Boolean): Unit = atomic(owner).store(value)
      op(owner, value)

    /** As `lazySet`: the write is not followed by the barrier a volatile one is. */
    inline def setRelease(owner: C, value: Boolean): Unit =
      def op(owner: C, value: Boolean): Unit = atomic(owner).store(value, memory_order_release)
      op(owner, value)
    inline def compareAndSet(owner: C, expected: Boolean, value: Boolean): Boolean =
      def op(owner: C, expected: Boolean, value: Boolean): Boolean =
        atomic(owner).compareExchangeStrong(expected, value)
      op(owner, expected, value)
    inline def getAndSet(owner: C, value: Boolean): Boolean =
      def op(owner: C, value: Boolean): Boolean = atomic(owner).exchange(value)
      op(owner, value)

private[async] final class RefField[C <: AnyRef, T, N <: String & Singleton] private ()

private[async] object RefField:
  inline def apply[C <: AnyRef, T, N <: String & Singleton](
      inline read: C => AnyRef | Null,
      inline write: (C, AnyRef | Null) => Unit
  ): RefField[C, T, N] = null.asInstanceOf[RefField[C, T, N]]

  extension [C <: AnyRef, T, N <: String & Singleton](field: RefField[C, T, N])
    private inline def atomic(owner: C): AtomicRef[AnyRef] =
      new AtomicRef[AnyRef](fromRawPtr(Intrinsics.classFieldRawPtr(owner, constValue[N])))
    inline def get(owner: C): T =
      def op(owner: C): T = atomic(owner).load().asInstanceOf[T]
      op(owner)
    inline def set(owner: C, value: T): Unit =
      def op(owner: C, value: T): Unit = atomic(owner).store(value.asInstanceOf[AnyRef])
      op(owner, value)
    inline def compareAndSet(owner: C, expected: T, value: T): Boolean =
      def op(owner: C, expected: T, value: T): Boolean =
        atomic(owner).compareExchangeStrong(expected.asInstanceOf[AnyRef], value.asInstanceOf[AnyRef])
      op(owner, expected, value)
    inline def getAndSet(owner: C, value: T): T =
      def op(owner: C, value: T): T = atomic(owner).exchange(value.asInstanceOf[AnyRef]).asInstanceOf[T]
      op(owner, value)
