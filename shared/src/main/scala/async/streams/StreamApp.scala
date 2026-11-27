package gears.async.streams

import gears.async.io.Backend
import gears.async.io.Io
import gears.async.Async
import gears.async.io.IpStreams

object StreamApp:
  type System = IpStreams
  type BackendInterface = Backend { type Interface <: System }

  trait IoSupport:
    val console: Console
    trait Console:
      self: console.type =>
      def println(msg: String)(using Async): Unit

  trait Simple(using BackendInterface):
    final def main(args: Array[String]): Unit =
      Io.run(run)

    def run(using Async, Io[System]): Unit
