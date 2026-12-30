package gears.streams.demos

import gears.async.Async
import gears.async.io.Interface
import gears.async.io.Io
import gears.async.streams.Stream
import gears.async.streams.StreamApp

import scala.concurrent.duration.*

import language.experimental.captureChecking
import language.experimental.separationChecking

/** `GearsTimer` with the streams: time as streams. */
object GearsStreamTimer {

  /** A wait, with a clock ticking beside it for as long as it lasts (`concurrently`): the ticker is stopped when the
    * wait has ended, and nothing here cancels it.
    */
  def run(wait: FiniteDuration = 5.seconds, tick: FiniteDuration = 1.second)(using
      io: Io[Interface],
      async: Async,
      support: StreamApp.IoSupport
  ): Unit = {
    import support.console.printLine
    def report(message: String): Stream[Nothing] = Stream.evalSink(printLine(message))
    val ticking = Stream.ticks(tick).sink(n => printLine(s"waited for ${tick * n}"))
    val waiting = report(s"Waiting for $wait...") ++ Stream.sleep(wait).concurrently(ticking) ++ report("timer fired")
    waiting.foreachDrop
  }
}
