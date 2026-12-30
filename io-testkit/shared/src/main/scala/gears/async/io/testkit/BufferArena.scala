package gears.async.io
package testkit

import gears.async.Async
import gears.async.streams.Resource
import gears.async.streams.Resource.Opening
import gears.async.streams.Scope

import java.nio.ByteBuffer

import language.experimental.captureChecking

/** Buffers that every backend's ops can fill and drain, allocated from one arena and freed together when the scope it
  * is opened in ends: for tests and demos written against `gears.async.io` alone, which need buffers but should not say
  * how a platform makes them. On Scala Native the kernel needs pointer-backed buffers, so an arena is a `Zone`; on the
  * JVM, a shared foreign memory arena, whose buffers are off the heap; on Scala.js, direct buffers. A buffer must not
  * be used once that scope has ended: on the JVM that throws, and on Scala Native it reads freed memory. Nothing else
  * closes an arena.
  */
trait BufferArena {
  self: BufferArena^ =>

  /** A buffer of `capacity` bytes, cleared: position 0, limit `capacity`. */
  def allocate(capacity: Int): ByteBuffer

  /** A buffer holding `bytes`, flipped and ready to drain. Empty input still gets one byte of storage. */
  def of(bytes: Array[Byte]): ByteBuffer = {
    val buf = allocate(math.max(bytes.length, 1))
    buf.put(bytes)
    buf.flip()
    buf
  }
}

/** An arena that whoever opened it frees, once, when its buffers are no longer used: what a platform has for
  * `BufferArena.open` to put in a scope, and a contract suite to keep from its first check to its last.
  */
private[gears] trait OwnedArena extends BufferArena {

  /** Frees every buffer allocated from this arena. */
  def free(): Unit
}

object BufferArena {

  private final class InScope(using Opening^) extends Resource with BufferArena {
    private val memory = PlatformArena.open()
    def allocate(capacity: Int): ByteBuffer = memory.allocate(capacity)
    def release()(using Ending^, Async^): Unit = memory.free()
  }

  /** Opens an arena, whose buffers are freed when `s` ends. */
  def open()(using s: Scope^, a: Async^): BufferArena^{s} = Resource.open(new InScope)

  /** Runs `body` with an arena of its own, whose buffers are freed afterwards. */
  def scoped[A](body: BufferArena^ => A)(using Async^): A = Scope(body(open()))
}
