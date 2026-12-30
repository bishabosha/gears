//> using scala 3.10.1
// A buffer that is lent for one call is what the call gives.
package gears.async.streams

import language.experimental.captureChecking

import gears.async.*

import java.nio.ByteBuffer

def test(pool: Buffers^)(using Async^): ByteBuffer = pool.lend(_.buffers(0))
