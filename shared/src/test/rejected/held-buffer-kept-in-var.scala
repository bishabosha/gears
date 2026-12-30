//> using scala 3.10.1
// A buffer that is held until a scope ends is kept after it.
package gears.async.streams

import language.experimental.captureChecking

import gears.async.*

import java.nio.ByteBuffer

class Keeper:
  private var kept: ByteBuffer | Null = null
  def test(pool: Buffers^)(using Async^): Unit = Scope.allowing[{pool}] { kept = pool.hold().buffers(0) }
