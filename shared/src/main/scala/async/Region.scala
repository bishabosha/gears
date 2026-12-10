package gears.async

import java.util.concurrent.atomic.AtomicInteger

/** What has been acquired with an `Async` that was lent to a block, and is released when the block is done and every
  * lease of it has ended: the last acquired first, each whatever the others did.
  *
  * A context made of one that has a region has it too: a new group's (`Async.group`), and a future's, whose own end
  * comes before the block's.
  */
final class Region private[async] (parent: Region | Null):
  private val holders = AtomicInteger(1) // the block, and each lease
  private var releases: List[() => Async ?=> Unit] = Nil // under the region's own lock

  /** Has `release` performed when the region is released, before what was added earlier. */
  private[async] def add(release: () => Async ?=> Unit): Unit =
    synchronized { releases = release :: releases }

  private def drop()(using Async): Unit =
    if holders.decrementAndGet() == 0 then
      val all = synchronized {
        val all = releases
        releases = Nil
        all
      }
      var failure: Throwable | Null = null
      var rest = all
      while rest.nonEmpty do
        // A release is not cut short: if whoever releases has been cancelled, as a server being stopped is, what the
        // release does that waits, a graceful close, is still done.
        try uninterruptible(rest.head())
        catch case e: Throwable => if failure == null then failure = e else failure.addSuppressed(e)
        rest = rest.tail
      if failure != null then throw failure

  /** Keeps this region, and those it is within, from being released until `unlease`. Only taken while the block still
    * holds the region.
    */
  private[async] def lease(): Unit =
    holders.incrementAndGet()
    if parent != null then parent.lease()

  /** Ends a lease: what no one holds any longer is released, here, the innermost first. */
  private[async] def unlease()(using Async): Unit =
    try drop()
    finally if parent != null then parent.unlease()

  /** The block is done: released now, unless leased. */
  private[async] def close()(using Async): Unit = drop()

object Region:
  /** A region within `async`'s, if it has one. */
  private[async] def within(async: Async): Region = Region(async.region)

  private[async] def lease(region: Region | Null): Unit = if region != null then region.lease()

  private[async] def unlease(region: Region | Null)(using Async): Unit = if region != null then region.unlease()
