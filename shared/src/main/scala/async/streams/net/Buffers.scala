package gears.async.streams.net

import gears.async.Async
import gears.async.Semaphore
import gears.async.streams.Resource

import java.nio.ByteBuffer
import java.util.concurrent.ConcurrentLinkedQueue

/** A server's buffers, for its connections to read into and write from: at most `count` buffers of `bufferSize` bytes,
  * each made by `allocate` when first wanted and then used again and again, so a connection costs no allocation of its
  * own. How a buffer is made is the platform's (`StreamApp.IoSupport.buffers`), and so is how long its memory lasts:
  * the pool is not used beyond that. It may be used from any thread, and calls `allocate` from whichever wants a
  * buffer, perhaps several at once.
  *
  * A connection holds two for as long as it is open, one for each direction, so `count` bounds how many are open at
  * once: one accepted while all the buffers are out waits for a connection to close.
  */
final class Buffers(val bufferSize: Int, val count: Int)(allocate: Int => ByteBuffer):
  require(bufferSize > 0, s"A buffer has room for something: $bufferSize")
  require(count > 0, s"A pool has buffers: $count")

  private val free = ConcurrentLinkedQueue[ByteBuffer]()
  private val out = Semaphore(count) // a permit for each buffer that may be out

  /** One of the buffers, cleared, for as long as the resource is held. Acquiring it waits while all of them are out. */
  val borrowed: Resource[ByteBuffer] = Resource:
    val permit = out.acquire()
    val pooled = free.poll()
    val buffer = if pooled != null then pooled else allocate(bufferSize)
    Resource.onRelease {
      buffer.clear()
      free.add(buffer)
      permit.release()
    }
    buffer
