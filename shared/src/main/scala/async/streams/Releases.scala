package gears.async.streams

import gears.async.Async
import gears.async.uninterruptible

/** What a `Resource.Owner` holds: the releases of what was acquired for it. Not capture checked: what is added is kept
  * until it is released, on trust.
  */
private[streams] final class Releases:
  // A list linked both ways, so that one is taken out wherever it is. Under its own lock.
  private var last: Releases.Entry | Null = null
  private var closed = false

  /** Has `release` performed when this is released, before what was added earlier, unless the entry is taken first. */
  private[streams] def add(release: () => Async ?=> Unit): Releases.Entry =
    val entry = Releases.Entry(this, release)
    synchronized {
      if closed then
        throw IllegalStateException("Acquired within a block that has ended: there is nothing to release it")
      val before = last
      entry.prev = before
      if before != null then before.next = entry
      last = entry
    }
    entry

  private[streams] def remove(entry: Releases.Entry): Boolean = synchronized {
    if entry.taken then false
    else
      entry.taken = true
      val before = entry.prev
      val after = entry.next
      if before != null then before.next = after
      if after != null then after.prev = before else last = before
      entry.prev = null
      entry.next = null
      true
  }

  /** Releases all of it, the last acquired first, each whatever the others did: the first failure is thrown once all
    * have been tried, with the others suppressed in it. Nothing more is taken.
    */
  private[streams] def close()(using Async): Unit =
    var entry = synchronized {
      closed = true
      val all = last
      last = null
      var e = all
      while e != null do
        e.taken = true
        e = e.prev
      all
    }
    var failure: Throwable | Null = null
    while entry != null do
      // A release is not cut short: if whoever releases has been cancelled, as a server being stopped is, what the
      // release does that waits, a graceful close, is still done.
      try uninterruptible(entry.release())
      catch case e: Throwable => if failure == null then failure = e else failure.addSuppressed(e)
      entry = entry.prev
    if failure != null then throw failure

private[streams] object Releases:

  /** One release of an owner's, which can be taken out of it: the owner does not perform it then. */
  final class Entry(owner: Releases, val release: () => Async ?=> Unit):
    var prev: Entry | Null = null
    var next: Entry | Null = null
    var taken = false

    /** Takes the release out. False if it is not there to take: taken already, or its owner has been released, and this
      * with it.
      */
    def take(): Boolean = owner.remove(this)
