package gears.async

/** What has been acquired with an `Async` that was lent to a block, and is released when the block is done: the last
  * acquired first, each whatever the others did.
  *
  * A context made of one that has a region has it too: a new group's (`Async.group`), and a future's, whose own end is
  * to come before the block's.
  */
final class Region private[async] ():
  // The releases, as a list linked both ways, so that one is taken out wherever it is. Under the region's own lock.
  private var last: Region.Entry | Null = null
  private var closed = false

  /** Has `release` performed when the region is released, before what was added earlier, unless the entry is taken
    * first. A region that has been released takes nothing more: this throws.
    */
  private[async] def add(release: () => Async ?=> Unit): Region.Entry =
    val entry = Region.Entry(this, release)
    synchronized {
      if closed then
        throw IllegalStateException("Acquired within a block that has ended: there is nothing to release it")
      val before = last
      entry.prev = before
      if before != null then before.next = entry
      last = entry
    }
    entry

  private def remove(entry: Region.Entry): Boolean = synchronized {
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

  /** The block is done: everything still here is released, and nothing more is taken. */
  private[async] def close()(using Async): Unit =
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

object Region:

  /** One release of a region's, which can be taken out of it: its region does not perform it then. */
  final class Entry private[async] (region: Region, private[async] val release: () => Async ?=> Unit):
    private[async] var prev: Entry | Null = null
    private[async] var next: Entry | Null = null
    private[async] var taken = false

    /** Takes the release out of its region. False if it is not there to take: taken already, or the region has been
      * released, and this with it.
      */
    private[async] def take(): Boolean = region.remove(this)
