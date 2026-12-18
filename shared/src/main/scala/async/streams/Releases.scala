package gears.async.streams

import gears.async.Async
import gears.async.uninterruptible

import language.experimental.captureChecking

/** What a `Scope` holds: the releases of what was opened in it. What is added is pure: whoever adds something that
  * captures has said, itself, that it is trusted to be kept until it is released (`Scope.bracket`).
  */
private[streams] final class Releases[C^]:
  // The last added first. Under its own lock.
  private var releases: List[() ->{C} (a: Async^) ?->{C} Unit] = Nil
  private var closed = false

  /** Has `release` performed when this is released, before what was added earlier. */
  private[streams] def add(release: () ->{C} (a: Async^) ?->{C} Unit): Unit = synchronized {
    if closed then throw IllegalStateException("Opened in a scope that has ended: there is nothing to close it")
    releases = release :: releases
  }

  /** Releases all of it, the last acquired first, each whatever the others did: the first failure is thrown once all
    * have been tried, with the others suppressed in it. Nothing more is taken.
    */
  private[streams] def close()(using Async^): Unit =
    var left = synchronized {
      closed = true
      val all = releases
      releases = Nil
      all
    }
    var failure: Throwable | Null = null
    while left.nonEmpty do
      // A release is not cut short: if whoever releases has been cancelled, as a server being stopped is, what the
      // release does that waits, a graceful close, is still done.
      try uninterruptible(left.head())
      catch case e: Throwable => if failure == null then failure = e else failure.addSuppressed(e)
      left = left.tail
    if failure != null then throw failure
