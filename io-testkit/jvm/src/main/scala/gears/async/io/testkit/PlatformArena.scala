package gears.async.io
package testkit

import gears.io.testkit.Allocator

import java.lang.foreign.Arena
import java.nio.ByteBuffer

/** opens an Arena that can allocate an IO backends preferred kind of ByteBuffer */
private[testkit] object PlatformArena extends Allocator {
  // The JVM's arenas: off-heap memory using a shared foreign memory arena.
  // Arenas are thread safe to allocate/close.
  def open(): OwnedArena = new OwnedArena {
    private val arena = Arena.ofShared()

    def allocate(capacity: Int): ByteBuffer = {
      require(capacity > 0, "Buffer capacity must be positive")
      arena.allocate(capacity.toLong).asByteBuffer()
    }

    def free(): Unit = arena.close()
  }
}
