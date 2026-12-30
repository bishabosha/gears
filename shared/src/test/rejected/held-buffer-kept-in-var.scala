//> using scala 3.10.1
// A buffer of a held set is kept after a use of it.
package gears.async.streams

import language.experimental.captureChecking

import gears.async.*

import java.nio.ByteBuffer

class Keeper:
  private var kept: ByteBuffer | Null = null
  def test(held: Held^): Unit = held.use { set => kept = set(0) }
