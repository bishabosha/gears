//> using scala 3.10.1
// A function that uses a buffer that is lent for one call is what the call gives.
package gears.async.streams

import language.experimental.captureChecking

import gears.async.*

import java.nio.ByteBuffer

def test(pool: Buffers^)(using Async^): () -> Int = pool.lend { set =>
  val buffer = set(0)
  () => buffer.position()
}
