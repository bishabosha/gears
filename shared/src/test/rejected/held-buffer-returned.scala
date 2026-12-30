//> using scala 3.10.1
// A buffer that is held until a scope ends is what the scope gives.
package gears.async.streams

import language.experimental.captureChecking

import gears.async.*

import java.nio.ByteBuffer

def test(pool: Buffers^)(using Async^): ByteBuffer = Scope.allowing[{pool}](pool.hold().buffers(0))
