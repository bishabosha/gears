package gears.async.streams

import gears.async.Async
import gears.async.uninterruptible

/** What a `Resource.Owner` holds: the releases of what was acquired for it. Not capture checked: what is added is kept
  * until it is released, on trust.
  */
private[streams] final class Releases:
  // The last added first. Under its own lock.
  private var releases: List[() => Async ?=> Unit] = Nil
  private var closed = false

  /** Has `release` performed when this is released, before what was added earlier. */
  private[streams] def add(release: () => Async ?=> Unit): Unit = synchronized {
    if closed then throw IllegalStateException("Acquired within a block that has ended: there is nothing to release it")
    releases = release :: releases
  }

  /** Releases all of it, the last acquired first, each whatever the others did: the first failure is thrown once all
    * have been tried, with the others suppressed in it. Nothing more is taken.
    */
  private[streams] def close()(using Async): Unit =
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
