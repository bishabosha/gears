package gears.async.streams

import gears.async.Async
import gears.async.io.Backend
import gears.async.io.Io
import gears.async.io.IpStreams

import java.nio.ByteBuffer

object StreamApp:
  type System = IpStreams
  type BackendInterface = Backend { type Interface <: System }

  trait IoSupport:
    val console: Console

    /** How the platform makes buffers for its backend's ops to read into and write from, as it does best: given a
      * capacity, a buffer of it, cleared. It may be called from any thread, and from several at once. The buffers are
      * for as long as the resource is held, and not to be used once it is released, when their memory is freed.
      */
    def buffers: Resource[Int => ByteBuffer]

    trait Console:
      self: console.type =>
      def printLine(msg: String)(using Async): Unit

  trait Simple[I <: System](using val b: BackendInterface { type Interface = I }):
    type Interface = b.Interface

    final def main(args: Array[String]): Unit =
      Io.run(run)

    def run(using Async, Io[Interface]): Unit
