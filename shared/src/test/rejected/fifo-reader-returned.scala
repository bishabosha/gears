//> using scala 3.10.1
// The read end of a FIFO is returned from the scope it was opened in.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.*
import gears.async.streams.{Scope, StreamApp}
import gears.async.streams.files.fifo

def opened(using Io[Fifos], StreamApp.IoSupport, Async^): Unit =
  val end = Scope(fifo.reader("/tmp/fifo"))
  println(end.read().fold(0)(_.size))
