package gears.async.tls

import gears.async.Async
import gears.async.io.testkit.BufferArena
import gears.async.streams.Resource
import gears.async.streams.StreamApp

import java.nio.ByteBuffer

/** What the suites make their buffers with: the testkit's arena, which is each platform's own kind. */
trait TlsTestSupport:
  protected given StreamApp.IoSupport:
    object console extends Console:
      def printLine(msg: String)(using Async): Unit = ()
    def buffers: Resource[Int => ByteBuffer] = Resource:
      val arena = BufferArena.open()
      Resource.onRelease(arena.close())
      arena.allocate
