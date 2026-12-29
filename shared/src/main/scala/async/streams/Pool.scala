package gears.async.streams

import gears.async.Async
import gears.async.Future

import java.util.ArrayDeque
import java.util.HashMap
import scala.annotation.tailrec
import scala.collection.mutable.Buffer
import scala.concurrent.duration.FiniteDuration
import scala.util.Success
import scala.util.control.NonFatal

import language.experimental.captureChecking
import caps.unsafe.unsafeAssumePure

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
  * Each resource is opened in a scope owned by the pool, and released when it is returned without `keep`, has been idle
  * longer than `idle`, exceeds `kept` idle per key, or the pool's scope ends. Resources leased at that point are
  * released on return.
  *
  * Idle expiry is checked on `lease` only; there is no background eviction. Liveness is not checked: see
  * `Lease.reused`.
  *
  * Under capture checking a lease and its value are typed for the borrower's scope and for the pool, and outlive
  * neither. The pool's per-resource scope is not tracked by the types.
  */
final class Pool[K, R] private (
    idle: FiniteDuration,
    kept: Int,
    capacity: R -> Int,
    awaited: K -> Boolean,
    open: K -> (Scope^, Async^) ?-> R
):
  this: Pool[K, R]^ =>
  import Pool.*

  private final class Entry(val value: R, val scope: Scope):
    var users = 0 // current leases
    var since = 0L // nanoTime when it became idle
    var broken = false // returned without `keep`: not leased again, released by its last user

    /** Whether it can take another lease. */
    def room: Boolean = !broken && users < capacity(value)

  /** Per-key state. Guarded by the pool's lock. */
  private final class Slot:
    private val waiting = ArrayDeque[Entry]() // idle, most recently returned first
    private val lent = ArrayDeque[Entry]() // leased with capacity > 1, oldest first
    var opening: Future.Promise[Unit] | Null = null // an open in flight that other callers wait on
    var alone = false // the last resource opened had capacity 1: do not wait on opens

    /** Whether it holds no state and can be dropped. */
    def spare: Boolean = waiting.isEmpty && lent.isEmpty && opening == null && !alone

    /** Removes and returns the entries idle longer than `idle`. */
    def stale(now: Long): List[Entry] =
      var found = List.empty[Entry]
      while !waiting.isEmpty && now - waiting.peekLast().since > idle.toNanos do found = waiting.pollLast() :: found
      found

    /** Moves all idle entries into `all`. */
    def drain(all: Buffer[Entry]): Unit =
      waiting.forEach(all += _)
      waiting.clear()

    /** Leases a leased entry with spare capacity, else the most recently returned idle one. */
    def lend(): Entry | Null =
      var found: Entry | Null = null
      val among = lent.iterator()
      while found == null && among.hasNext do
        val entry = among.next()
        if entry.room then found = entry
      if found == null then
        found = waiting.pollFirst()
        if found != null && capacity(found.value) > 1 then lent.addLast(found)
      if found != null then found.users += 1
      found

    /** Records a newly opened entry, leased to its opener. */
    def add(entry: Entry): Unit =
      entry.users = 1
      alone = capacity(entry.value) <= 1
      if !alone then lent.addLast(entry)

    /** Ends one lease of `entry`. Without `keep` it is marked broken. */
    def unlend(entry: Entry, keep: Boolean): Unit =
      entry.users -= 1
      if !keep then entry.broken = true
      if entry.broken || entry.users == 0 then lent.remove(entry): Unit

    /** Makes `entry` idle. Returns the entry evicted to stay within `kept`, if any. */
    def rest(entry: Entry, now: Long): Entry | Null =
      entry.since = now
      waiting.addFirst(entry)
      if waiting.size > kept then waiting.pollLast() else null

  // Guarded by the pool's lock.
  private val slots = HashMap[K, Slot]()
  private var closed = false

  /** The slot of `key`, created if absent. Call only to store into it. */
  private def slotOf(key: K): Slot =
    var slot = slots.get(key)
    if slot == null then
      slot = Slot()
      slots.put(key, slot)
    slot

  private def close(entry: Entry)(using Async^): Unit =
    try entry.scope.close()
    catch case NonFatal(_) => () // no user left to report it to

  /** One locked step of `lease`: an entry, an open in flight to wait on, or permission to open. Also returns the
    * expired entries to release.
    */
  private def take(key: K, fresh: Boolean): (Entry | Wait | Open, List[Entry]) = synchronized {
    if closed then throw new IllegalStateException("The pool is closed")
    val slot = slots.get(key)
    val stale = if slot == null then Nil else slot.stale(System.nanoTime())
    val found = if slot == null || fresh then null else slot.lend()
    val made: Entry | Wait | Open =
      if found != null then found
      else if fresh || !awaited(key) || (slot != null && slot.alone) then Open(null)
      else if slot != null && slot.opening != null then Wait(slot.opening.nn)
      else
        // Later callers wait on this open.
        val promise = Future.Promise[Unit]()
        slotOf(key).opening = promise
        Open(promise)
    if slot != null && slot.spare then slots.remove(key)
    (made, stale)
  }

  /** Repeats `take` until it yields an entry or permission to open. */
  @tailrec
  private def find(key: K, fresh: Boolean)(using Async^): Entry | Open =
    val (made, stale) = take(key, fresh)
    stale.foreach(close)
    made match
      case wait: Wait =>
        wait.on.asFuture.awaitResult: Unit
        find(key, fresh)
      case entry: Entry => entry
      case open: Open   => open

  /** Records the outcome of an open (`entry` is null on failure) and wakes the callers waiting on `told`. */
  private def opened(key: K, entry: Entry | Null, told: Future.Promise[Unit] | Null): Unit =
    synchronized {
      if entry != null then slotOf(key).add(entry)
      if told != null then
        // The slot exists at least for `opening`, and may now be empty.
        val slot = slots.get(key)
        slot.opening = null
        if slot.spare then slots.remove(key)
    }
    if told != null then told.complete(Success(()))

  /** Opens a resource for `key` in a scope of its own. */
  private def make(key: K, told: Future.Promise[Unit] | Null)(using Async^): Entry =
    val scope = Scope.alone()
    val entry =
      try new Entry(open(key)(using scope), scope)
      catch
        case e: Throwable =>
          opened(key, null, told)
          if Scope.released(e) then
            try scope.close()
            catch case NonFatal(released) => if released ne e then e.addSuppressed(released)
          throw e
    opened(key, entry, told)
    entry

  /** Ends one lease of `entry`. Returns the entry to release, if any: `entry` itself, or one evicted by it. */
  private def giveBack(key: K, entry: Entry, keep: Boolean): Entry | Null = synchronized {
    val slot = slots.get(key)
    if slot != null then slot.unlend(entry, keep)
    else
      entry.users -= 1
      if !keep then entry.broken = true
    if entry.users == 0 && !entry.broken && !closed && kept > 0 then
      (if slot != null then slot else slotOf(key)).rest(entry, System.nanoTime())
    else
      if slot != null && slot.spare then slots.remove(key)
      if entry.users == 0 then entry else null
  }

  /** Leases a resource for `key` until the scope ends: a leased one with spare capacity, else the most recently
    * returned idle one, else a new one. `fresh` forces a new one. On return it is kept if `keep` was called, and
    * released otherwise.
    *
    * A resource with capacity above 1 is shared by concurrent leases up to that capacity, and becomes idle when the
    * last ends. If any of them returns it without `keep`, it takes no further leases and is released by the last.
    *
    * For an `awaited` key, callers arriving during an open wait for it and share its result if it has capacity. If it
    * has capacity 1 or fails, each opens its own, and the key is not waited on again until one of its resources has
    * capacity above 1.
    */
  def lease(key: K, fresh: Boolean = false)(using s: Scope^, a: Async^): Lease[R]^{s, this} =
    val (entry, reused) = find(key, fresh) match
      case found: Entry => (found, true)
      case open: Open   => (make(key, open.told), false)
    // Unchecked: the scope may end after the pool has, which this bears, there being nothing left to keep.
    val giving: (Boolean, Async^) -> Unit = unsafeAssumePure: (keep: Boolean, async: Async^) =>
      val extra = giveBack(key, entry, keep)
      if extra != null then close(extra)(using async)
    Scope.borrowing[{this}](new Leased(entry.value, reused))(lease => giving(lease.kept, summon[Async]))

  private final class Leased(val value: R, val reused: Boolean) extends Lease[R]:
    @volatile var kept = false
    def keep(): Unit = kept = true

  private def closeAll()(using Async^): Unit =
    val buf = Buffer.empty[Entry]
    synchronized {
      closed = true
      slots
        .values()
        .forEach: slot =>
          slot.drain(buf)
    }
    buf.foreach(close)

object Pool:

  /** Outcome of `take`: wait on an open in flight. */
  private final class Wait(val on: Future.Promise[Unit])

  /** Outcome of `take`: open a resource, and complete `told` afterwards if not null. */
  private final class Open(val told: Future.Promise[Unit] | Null)

  /** A leased resource, valid for the scope it was leased in. */
  trait Lease[+R]:
    def value: R^{this}

    /** Whether it was taken from the pool. A reused resource may have gone stale while idle, as a connection closed by
      * its server: a failure on it may be worth retrying on a `fresh` lease.
      */
    def reused: Boolean

    /** Marks it reusable, so that it is kept on return. Not calling it releases the resource, which is the right
      * outcome when its user failed or left it mid-exchange.
      */
    def keep(): Unit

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
    Scope.bracket(new Pool[K, R](idle, kept, capacity, awaited, opening))(_.closeAll())
