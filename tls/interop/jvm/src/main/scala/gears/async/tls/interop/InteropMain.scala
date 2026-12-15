package gears.async.tls.interop

import gears.async.io.Io
import gears.async.io.nio.NioBackend

object InteropMain:
  def main(args: Array[String]): Unit =
    Io.run(using NioBackend)(Interop.run(args.toSeq))
    System.exit(0) // whatever threads the backend still has
