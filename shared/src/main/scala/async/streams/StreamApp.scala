package gears.async.streams

import gears.async.Async

import java.nio.ByteBuffer

import language.experimental.captureChecking

object StreamApp:
  trait IoSupport:
    val console: Console

    /** How the platform makes buffers for its backend's ops to read into and write from, as it does best: given a
      * capacity, a buffer of it, cleared. It may be called from any thread, and from several at once. The buffers are
      * for as long as the scope they were made in, and not to be used once it has ended, when their memory is freed.
      */
    def buffers()(using s: Scope^, a: Async^): Int ->{s} ByteBuffer

    trait Console:
      self: console.type =>
      def printLine(msg: String)(using Async^): Unit
