package gears.async.streams

import gears.async.Async
import gears.async.Semaphore
import gears.async.Uses

import java.util.HashMap
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

import language.experimental.captureChecking
import language.experimental.separationChecking
import caps.unsafe.{unsafeAssumePure, untrackedCaptures}

/** A keyed pool of reusable resources, such as a client's connections per server.
  * {{{
  * Scope:
  *   val pool = Pool[Address, Connection](idle = 30.seconds, kept = 4)(address => tcp.connect(address))
  *   Scope:
  *     val lease = pool.lease(address) // idle or new
  *     exchange(lease.value)
  *     lease.keep()                    // reusable
  *   // returned here; closed instead if `keep` was not called
  * }}}
  * Each resource is opened in a scope within the pool's own, and released when it is returned without `keep`, has been
  * idle longer than `idle`, exceeds `kept` idle per key, or the pool's scope ends: then all of them are, those on lease
  * too, and the pool waits for any still being opened, so that none outlasts it. Giving back a lease of it afterwards
  * does nothing.
  *
  * Idle expiry is checked on `lease` only; there is no background eviction. Liveness is not checked: see
  * `Pool.Lease.reused`.
  *
  * Under capture checking a lease and its value are typed for the borrower's scope and for the pool, and outlive
  * neither.
  */
final class Pool[K, R] private (
    idle: FiniteDuration,
    kept: Int,
    capacity: R -> Int,
    awaited: K -> Boolean,
    open: K -> (Scope^, Async^) ?-> R,
    own: Scope^ // what is opened is of scopes within it, and it is within the pool's
):
  this: Pool[K, R]^ =>
  import Pool.*

  /** A resource, and the scope it is open in. Guarded by the pool's lock. */
  private final class Entry(val value: R, val scope: Scope^{}):
    @untrackedCaptures var users = 1 // current leases
    @untrackedCaptures var since = 0L // nanoTime when it became idle
    @untrackedCaptures var broken = false // returned without `keep`: not leased again, released by its last user

  /** Per-key state, there while the key has leases or entries. Guarded by the pool's lock. */
  private final class Slot(val key: K):
    @untrackedCaptures var leases = 0 // current, and being made
    @untrackedCaptures @volatile var single = false // the last resource opened had capacity 1: do not wait on opens
    // Those that may be leased, the most recently returned first: idle, or of capacity > 1.
    @untrackedCaptures var entries = List.empty[Entry]
    val opening = Semaphore(1) // to open one that others wait on

  // Guarded by the pool's lock.
  private val slots = HashMap[K, Slot]()
  // Of the pool, to open a resource. Ended, under the pool's lock, as the pool is closed.
  private val opens = Uses()

  private def refused(): Nothing = throw new IllegalStateException("The pool is closed")

  private def enter(key: K): Slot = synchronized {
    if opens.isEnded then refused()
    val slot = slots.computeIfAbsent(key, new Slot(_))
    slot.leases += 1
    slot
  }

  private def leave(slot: Slot): Unit = synchronized {
    slot.leases -= 1
    if slot.leases == 0 && slot.entries.isEmpty then slots.remove(slot.key)
  }

  private def close(entry: Entry)(using Async^): Unit =
    try own.end(entry.scope)
    catch case NonFatal(_) => () // no user left to report it to

  /** Leases an entry there is: one leased already that has room, else the most recently returned idle one. Releases
    * those idle for too long.
    */
  private def find(slot: Slot)(using Async^): Entry | Null =
    val (found, stale) = synchronized {
      val now = System.nanoTime()
      val (stale, fine) = slot.entries.partition(entry => entry.users == 0 && now - entry.since > idle.toNanos)
      val found = fine
        .find(entry => entry.users > 0 && entry.users < capacity(entry.value))
        .orElse(fine.find(_.users == 0))
      found.foreach(_.users += 1)
      slot.entries = fine.filter(entry => entry.users == 0 || capacity(entry.value) > 1)
      (found, stale)
    }
    stale.foreach(close)
    found.orNull

  /** Leases a new entry, opened in a scope of its own. */
  private def make(slot: Slot)(using Async^): Entry =
    opens.use {
      val scope: Scope^{} = unsafeAssumePure(own.begin()) // unchecked: the entry's, which is the pool's
      val value =
        try scope.releasedIfFailing(open(slot.key)(using scope))
        catch
          case e: Throwable =>
            own.end(scope)
            throw e
      val entry = new Entry(value, scope)
      synchronized {
        // It is closed once this is over.
        if opens.isEnded then refused()
        slot.single = capacity(entry.value) <= 1
        if !slot.single then slot.entries = entry :: slot.entries
      }
      entry
    }(refused())

  /** Ends one lease of `entry`: it is idle if that was the last, or released, if it is not to be kept. */
  private def giveBack(slot: Slot, entry: Entry, keep: Boolean)(using Async^): Unit =
    val extra = synchronized {
      entry.users -= 1
      if !keep then entry.broken = true
      val last = entry.users == 0
      if last || entry.broken then slot.entries = slot.entries.filter(_ ne entry)
      if !last then Nil
      else if opens.isEnded then Nil // closed with the pool
      else if entry.broken then List(entry)
      else
        entry.since = System.nanoTime()
        slot.entries = entry :: slot.entries
        val extra = slot.entries.filter(_.users == 0).drop(kept)
        slot.entries = slot.entries.filterNot(extra.contains)
        extra
    }
    leave(slot)
    extra.foreach(close)

  /** Leases a resource for `key` until the scope ends: a leased one with spare capacity, else the most recently
    * returned idle one, else a new one. `fresh` forces a new one. On return it is kept if `keep` was called, and
    * released otherwise.
    *
    * A resource with capacity above 1 is shared by concurrent leases up to that capacity, and becomes idle when the
    * last ends. If any of them returns it without `keep`, it takes no further leases and is released by the last.
    *
    * For an `awaited` key, callers arriving during an open wait for it and share its result if it has capacity: if it
    * has none left, or the open failed, the next of them opens one. If it has capacity 1 each opens its own.
    */
  def lease(key: K, fresh: Boolean = false)(using s: Scope^, a: Async^): Lease[R]^{s, this} =
    val slot = enter(key)
    val (entry, reused) =
      try
        var found = if fresh then null else find(slot)
        var made: Entry | Null = null
        if found == null && !fresh && awaited(key) && !slot.single then
          slot.opening.withPermit:
            found = find(slot)
            if found == null && !slot.single then made = make(slot)
        if found != null then (found, true) else (if made != null then made else make(slot), false)
      catch
        case e: Throwable =>
          leave(slot)
          throw e
    // Unchecked: the scope may end after the pool has, which this bears, there being nothing left to keep.
    val giving: (Boolean, Async^) -> Unit = unsafeAssumePure: (keep: Boolean, async: Async^) =>
      giveBack(slot, entry, keep)(using async)
    Scope.bracket[{this}](new Lease(entry.value, reused))(lease => giving(lease.kept, summon[Async]))

  /** Closes all it opened, once what is being opened is. */
  private def close()(using Async^): Unit =
    synchronized {
      opens.end()
      slots.values().forEach(_.entries = Nil)
    }
    opens.close()
    try own.close()
    catch case NonFatal(_) => () // no user left to report it to

object Pool:

  /** A leased resource, valid for the scope it was leased in.
    *
    * @param reused
    *   whether it was taken from the pool. A reused resource may have gone stale while idle, as a connection closed by
    *   its server: a failure on it may be worth retrying on a `fresh` lease
    */
  final class Lease[+R] private[Pool] (resource: R, val reused: Boolean):
    @untrackedCaptures @volatile private[Pool] var kept = false

    def value: R^{this} = resource

    /** Marks it reusable, so that it is kept on return. Not calling it releases the resource, which is the right
      * outcome when its user failed or left it mid-exchange.
      */
    def keep(): Unit = kept = true

  /** A pool of the resources `open` opens per key, released with the scope. At most `kept` are idle per key, none for
    * longer than `idle`.
    * {{{
    * Pool[Address, Connection](idle = 30.seconds, kept = 4)(address => tcp.connect(address))
    * }}}
    * `capacity` is the number of concurrent leases a resource takes: 1 by default, more for a multiplexed connection.
    * It is evaluated on each lease, and values below 1 count as 1. `awaited` marks the keys whose resources may have
    * capacity above 1, which is known only once one is open: concurrent callers wait for an open in flight instead of
    * each opening their own.
    */
  def apply[K, R](
      idle: FiniteDuration,
      kept: Int,
      capacity: R -> Int = (_: R) => 1,
      awaited: K -> Boolean = (_: K) => false
  )[C^](
      open: K ->{C} (s: Scope^, a: Async^) ?->{C} R^{s, C}
  )(using
      s: Scope^,
      a: Async^
  ): Pool[K, R]^{s, C} =
    require(kept >= 0, "negative pool size")
    // Unchecked: resources are owned by the pool with their scopes, and `open` is held as long as the pool.
    val opening = unsafeAssumePure(open).asInstanceOf[K -> (Scope^, Async^) ?-> R]
    val own = s.begin()
    Scope.bracket(new Pool[K, R](idle, kept, capacity, awaited, opening, own))(_.close())
