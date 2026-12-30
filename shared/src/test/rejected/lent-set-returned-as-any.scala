//> using scala 3.10.1
// A set that is lent for one call is what the call gives, as an `Any`.
package gears.async.streams

import language.experimental.captureChecking

import gears.async.*

import java.nio.ByteBuffer

def test(pool: Buffers^)(using Async^): Any = pool.lend(held => held)
