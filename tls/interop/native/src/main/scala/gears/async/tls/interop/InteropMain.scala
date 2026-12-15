package gears.async.tls.interop

import gears.async.io.Io
import gears.async.io.eventpolling.EventPollingBackend

object InteropMain:
  def main(args: Array[String]): Unit =
    Io.run(using EventPollingBackend)(Interop.run(args.toSeq))
    System.exit(0)
