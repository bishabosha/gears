//> using scala 3.10.1
// A buffer of a held set is kept in what goes on after its scope.
package gears.async.streams

import language.experimental.captureChecking

import gears.async.*

import java.nio.ByteBuffer

class Keeper:
  private var kept: ByteBuffer | Null = null
  def test(set: Buffers.Set^): Unit = kept = set(0)
