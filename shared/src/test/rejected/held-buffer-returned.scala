//> using scala 3.10.1
// A buffer of a held set is what a use of it gives, to be used when the set may have ended.
package gears.async.streams

import language.experimental.captureChecking

import gears.async.*

import java.nio.ByteBuffer

def test(held: Held^): Int =
  val buffer = held.use(_(0))
  buffer.position()
