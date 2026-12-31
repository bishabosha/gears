package gears.async.streams

import gears.async.Async
import gears.async.io.Deadline
import gears.async.io.Interface
import gears.async.io.Io

import language.experimental.captureChecking
import language.experimental.separationChecking

/** A deadline that can be moved (`Deadline`), and the stream of its passing: the timer of something that keeps one
  * deadline and recomputes it as things happen, as a connection does that must acknowledge within a time, or close when
  * it has been idle. The deadline is moved, never cancelled and set anew.
  */
trait Alarm extends Deadline:

  /** An element each time the deadline passes, for one runner at a time. The next is waited for once downstream is done
    * with the one before, so a stage that moves the deadline as it takes an expiry is waited on at the new one. One
    * that leaves the deadline where it was, in the past, is given another expiry at once.
    *
    * A deadline moved while an expiry is on its way downstream does not take that expiry back: whoever takes it checks
    * the time.
    */
  def expiries: Stream[Unit]

object Alarm:

  /** An alarm whose deadline is `nanoTime`, on `System.nanoTime`'s clock: one timer of the backend's (`deadlineTimer`),
    * performed again each time it is waited for.
    */
  def apply(nanoTime: Long)(using io: Io[Interface]): Alarm =
    val timer = io.ops.deadlineTimer(nanoTime)
    new Alarm:
      export timer.{deadline, moveTo}
      final def expiries: Stream[Unit] = Stream.withEmitter { emit =>
        while true do
          io.perform(timer)
          emit(())
      }
