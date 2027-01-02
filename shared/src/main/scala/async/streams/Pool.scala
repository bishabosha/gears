package gears.async.streams

import gears.async.Async
import gears.async.Future
import gears.async.uninterruptible

import gears.async.io.ClosedChannelException

import java.util.HashMap
import java.util.concurrent.CancellationException
import scala.annotation.tailrec
import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success}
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
  * Each resource lives in a future of the pool's, which opens it in a scope and waits there until it is cancelled. That
  * is when it is returned without `keep`, has been idle longer than `idle`, exceeds `kept` idle per key, or the pool's
  * scope ends: then all are, those on lease and those being opened too, and waited for, so that none outlasts the pool.
  *
  * Idle expiry is checked on `lease` only; there is no background eviction. Liveness is not checked: see
  * `Pool.Lease.reused`.
  *
  * Under capture checking a lease and its value are typed for the borrower's scope and for the pool, and outlive
  * neither.
  */
sealed abstract class Pool[K, R] private (idle: FiniteDuration, kept: Int, capacity: R -> Int):
  import Pool.*

  /** Opens a resource for `key`, in a scope of its own, to be ended by the pool or with it. */
  private[Pool] def open(key: K)(using Async^): Owned[R]

  /** A resource, open until it is ended. Guarded by the pool's lock. */
  private final class Entry(val resource: Owned[R]):
    def value: R = resource.value
    @untrackedCaptures var users = 1 // current leases
    @untrackedCaptures var since = 0L // nanoTime when it became idle
    @untrackedCaptures var broken = false // returned without `keep`: not leased again, released by its last user

  /** Per-key state, there while the key has leases or entries. Guarded by the pool's lock. */
  private final class Slot(val key: K):
    @untrackedCaptures var leases = 0 // current, and being made
    @untrackedCaptures var single = false // the last resource opened had capacity 1: do not wait on opens
    // Those that may be leased, the most recently returned first: idle, or of capacity > 1.
    @untrackedCaptures var entries = List.empty[Entry]
    // Of one being opened that others wait for: completed as it is open, or with what it failed with.
    @untrackedCaptures var opening: Future.Promise[Unit] | Null = null

  // Guarded by the pool's lock.
  private val slots = HashMap[K, Slot]()

  private def enter(key: K): Slot = synchronized {
    val slot = slots.computeIfAbsent(key, new Slot(_))
    slot.leases += 1
    slot
  }

  private def leave(slot: Slot): Unit = synchronized {
    slot.leases -= 1
    if slot.leases == 0 && slot.entries.isEmpty then slots.remove(slot.key)
  }

  /** Has the resources of `entries` closed, and waits until they are. */
  private def close(entries: List[Entry])(using Async^): Unit =
    entries.foreach(_.resource.cancel())
    entries.foreach: entry =>
      try entry.resource.end()
      catch case NonFatal(_) => () // no user left to report it to

  /** Leases an entry there is, one leased already that has room, else the most recently returned idle one: or waits for
    * the one being opened, and looks again. If there is neither it leases a new one, for others to wait for. Releases
    * those idle for too long.
    *
    * @return
    *   the entry, and whether it was there
    */
  @tailrec
  private def find(slot: Slot)(using Async^): (Entry, Boolean) =
    val (found, ahead, mine, stale) = synchronized {
      val now = System.nanoTime()
      val (stale, fine) = slot.entries.partition(entry => entry.users == 0 && now - entry.since > idle.toNanos)
      val found = fine
        .find(entry => entry.users > 0 && entry.users < capacity(entry.value))
        .orElse(fine.find(_.users == 0))
        .orNull
      if found != null then found.users += 1
      slot.entries = fine.filter(entry => entry.users == 0 || capacity(entry.value) > 1)
      val ahead = if slot.single then null else slot.opening
      val mine = if found == null && ahead == null then Future.Promise[Unit]() else null
      if mine != null && !slot.single then slot.opening = mine
      (found, ahead, mine, stale)
    }
    close(stale)
    if found != null then (found, true)
    else if mine != null then
      val made =
        try Success(make(slot))
        catch case e: Throwable => Failure(e)
      synchronized { if slot.opening eq mine then slot.opening = null }
      mine.complete(made.map(_ => ()))
      (made.get, false)
    else
      ahead.nn.awaitResult match
        case Failure(NonFatal(e)) if !e.isInstanceOf[CancellationException] => throw e
        case _                                                              => find(slot)

  /** Leases a new entry. */
  private def make(slot: Slot)(using Async^): Entry =
    val entry = new Entry(open(slot.key))
    synchronized {
      slot.single = capacity(entry.value) <= 1
      if !slot.single then slot.entries = entry :: slot.entries
    }
    entry

  /** Ends one lease of `entry`: it is idle if that was the last, or released, if it is not to be kept. */
  private def giveBack(slot: Slot, entry: Entry, keep: Boolean)(using Async^): Unit =
    val extra = synchronized {
      entry.users -= 1
      if !keep then entry.broken = true
      val last = entry.users == 0
      if last || entry.broken then slot.entries = slot.entries.filter(_ ne entry)
      if !last then Nil
      else if entry.broken then List(entry)
      else
        entry.since = System.nanoTime()
        slot.entries = entry :: slot.entries
        val extra = slot.entries.filter(_.users == 0).drop(kept)
        slot.entries = slot.entries.filterNot(extra.contains)
        extra
    }
    leave(slot)
    close(extra)

  /** Leases a resource for `key` until the scope ends: a leased one with spare capacity, else the most recently
    * returned idle one, else a new one. `fresh` forces a new one. On return it is kept if `keep` was called, and
    * released otherwise.
    *
    * A resource with capacity above 1 is shared by concurrent leases up to that capacity, and becomes idle when the
    * last ends. If any of them returns it without `keep`, it takes no further leases and is released by the last.
    *
    * Whether what a key opens has room for more is known only once one is open. So those who ask as the first is being
    * opened wait for it. They share it if it has room, and the next of them opens another once it is full. If it has
    * capacity 1 each opens its own, at once, and so do those who ask later. If it fails to open they fail with it: but
    * if whoever was opening it is cancelled, the next of them opens one.
    */
  def lease(key: K, fresh: Boolean = false)(using s: Scope^, a: Async^): Lease[R]^{s, this} =
    val slot = enter(key)
    val (entry, reused) =
      try
        if fresh then (make(slot), false) else find(slot)
      catch
        case e: Throwable =>
          leave(slot)
          throw e
    Scope.open[{this}](new Lease[R](entry.value, reused) {
      def release()(using Ending^, Async^): Unit = giveBack(slot, entry, this.kept)
    })

object Pool:

  /** A leased resource, valid for the scope it was leased in.
    *
    * @param reused
    *   whether it was taken from the pool. A reused resource may have gone stale while idle, as a connection closed by
    *   its server: a failure on it may be worth retrying on a `fresh` lease
    */
  sealed abstract class Lease[+R] private[Pool] (resource: R, val reused: Boolean)(using Scope.Opening^)
      extends Scope.Resource:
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
    * It is evaluated on each lease, and values below 1 count as 1. `open` may use shared capabilities only, as what it
    * opens is used by one borrower after another, from any future.
    *
    * What `open` uses is to last as long as the pool's scope does, as the resources are released when that ends.
    */
  def apply[K, R](
      idle: FiniteDuration,
      kept: Int,
      capacity: R -> Int = (_: R) => 1
  )[C^ <: {caps.any.only[caps.SharedCapability]}, X^ >: C](
      open: K ->{C} (s: Scope.Of[C]^, a: Async^) ?->{C} R^{s, C}
  )(using
      s: (Scope { type C = X })^,
      a: Async^
  ): Pool[K, R]^{s, C} = trusted(idle, kept, capacity)(open)

  /** As `apply`, in a scope that does not say what its releases may use: for who has opened there, or been given for
    * longer, all that `open` uses.
    */
  private[async] def trusted[K, R](
      idle: FiniteDuration,
      kept: Int,
      capacity: R -> Int
  )[C^ <: {caps.any.only[caps.SharedCapability]}](
      open: K ->{C} (s: Scope.Of[C]^, a: Async^) ?->{C} R^{s, C}
  )(using
      s: Scope^,
      a: Async^
  ): Pool[K, R]^{s, C} =
    require(kept >= 0, "negative pool size")
    val opening = open
    Scope.extend[{C}]: (own, _) ?=>
      new Pool[K, R](idle, kept, capacity) {
        // Unchecked: a resource stays in the scope it is opened in, and what it is made of outlasts the pool.
        private[Pool] def open(key: K)(using Async^): Owned[R] = openIn[{C}, R](own)(unsafeAssumePure(opening(key)))
      }

  /** What is open until it is ended, or its owner is: a scope, a future of which opened it, in a scope of its own, and
    * holds that open.
    */
  private[Pool] final class Owned[+A](val value: A, life: Future[Unit]):

    /** Has it closed, and waits until it is. */
    def end()(using Async^): Unit =
      life.cancel()
      uninterruptible(life.awaitResult) match
        case Failure(e) if !e.isInstanceOf[CancellationException] => throw e
        case _                                                    => ()

    /** Has it closed, without waiting. */
    def cancel(): Unit = life.cancel()

  /** Opens something in a future of `owner`'s, and so has it closed before anything opened in `owner` is released, if
    * it is not ended earlier. Fails with an `IOException` if `owner` has ended.
    */
  private def openIn[X^, A](owner: Scope^)(using
      a: Async^
  )[B^](
      body: (s: Scope.Of[X]^, own: Async^) ?->{B} A
  ): Owned[A] =
    // Unchecked: only spawned with, which waits for nothing of the caller's.
    val spawn = unsafeAssumePure(owner.spawn)
    def over = spawn.group.isCancelled
    if over then throw new ClosedChannelException
    val opened = Future.Promise[A]()
    val life = Future {
      try
        Scope.run[X]:
          opened.complete(Success(body))
          try Future.Promise[Unit]().await
          catch case _: CancellationException => () // so that what closing it fails with is the future's failure
      catch
        case e: Throwable =>
          opened.complete(Failure(e)) // which does nothing if it was opened
          throw e
    }(using spawn, spawn)
    try Owned(opened.await, life)
    catch
      case e: Throwable =>
        life.cancel()
        uninterruptible(life.awaitResult): Unit
        val late = e.isInstanceOf[CancellationException] && over && !a.group.isCancelled
        throw if late then new ClosedChannelException else e
