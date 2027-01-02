package gears.async.io.testkit

import gears.async.Async
import gears.async.default.given
import gears.async.streams.Scope

import java.nio.ByteBuffer

/** When an arena's buffers are freed: on the JVM, using one after that throws, so it can be told. */
class BufferArenaSuite extends munit.FunSuite {

  private def freed(buf: ByteBuffer): Boolean =
    try
      buf.get(0)
      false
    catch case _: IllegalStateException => true

  test("an arena's buffers are freed when the scope it was opened in ends, and not before") {
    Async.blocking {
      val (buf, during) = Scope {
        val buf = BufferArena.open().allocate(8)
        (buf, freed(buf))
      }
      assert(!during, "freed while its scope was running")
      assert(freed(buf), "not freed when its scope ended")
    }
  }

  test("an arena of a body's own is freed after it, also where it fails") {
    Async.blocking {
      val returned = BufferArena.scoped(_.of(Array[Byte](1, 2)))
      assert(freed(returned), "not freed after its body")
      var kept: ByteBuffer | Null = null
      intercept[ArithmeticException] {
        BufferArena.scoped { arena =>
          kept = arena.allocate(8)
          throw ArithmeticException()
        }
      }
      assert(freed(kept.nn), "not freed after its body failed")
    }
  }
}
