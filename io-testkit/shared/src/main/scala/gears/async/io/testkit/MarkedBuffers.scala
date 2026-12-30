package gears.async.io
package testkit

import gears.async.Async
import gears.async.streams.Scope
import gears.async.streams.StreamApp

import java.nio.ByteBuffer
import java.util.concurrent.ConcurrentLinkedQueue

/** Buffers that are marked where they would be freed, as the scope they were asked for in ends, and are there still: so
  * that a suite can tell whether anything was done with one after. They are `allocate`'s, which are to outlive that.
  */
final class MarkedBuffers(allocate: Int => ByteBuffer) extends StreamApp.IoSupport:
  private val Mark = 0x5a.toByte
  private val freed = new ConcurrentLinkedQueue[ByteBuffer]

  object console extends Console:
    def printLine(msg: String)(using Async): Unit = ()
    def input: gears.async.streams.Stream[gears.async.streams.Bytes] = gears.async.streams.Stream.empty
    def charset: java.nio.charset.Charset = java.nio.charset.StandardCharsets.UTF_8

  def buffers()(using Scope, Async): Int => ByteBuffer =
    val made = new ConcurrentLinkedQueue[ByteBuffer]
    Scope.bracket(())(_ =>
      made.forEach { buffer =>
        val all = buffer.duplicate()
        all.clear()
        while all.hasRemaining() do all.put(Mark)
        freed.add(buffer): Unit
      }
    )
    size =>
      val buffer = allocate(size)
      made.add(buffer)
      buffer

  /** How many buffers were freed. */
  def count: Int = freed.size

  /** How many of them were written into after. */
  def writtenSince: Int =
    var found = 0
    freed.forEach { buffer =>
      val all = buffer.duplicate()
      all.clear()
      var marked = true
      while marked && all.hasRemaining() do marked = all.get() == Mark
      if !marked then found += 1
    }
    found
