package gears.async.streams

import gears.async.Async

import java.util.ArrayDeque
import java.util.HashMap
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

import language.experimental.captureChecking
import caps.unsafe.unsafeAssumePure

/** Things that are opened, kept when they are done with, and used again by whoever next asks for the like: the
  * connections of a client to the servers it asks things of, each kept for the next request to the same server.
  * {{{
  * Scope:
  *   val pool = Pool[Address, Connection](idle = 30.seconds, kept = 4)(address => tcp.connect(address))
  *   ...
  *   Scope:
  *     val lease = pool.lease(address)  // one that was kept, or a new one
  *     exchange(lease.value)
  *     lease.keep()                     // fit to be used again
  *   // back in the pool here; closed here, had it not been said to be kept
  * }}}
  * What is opened for a key is opened in a scope of its own, which the pool ends: when the thing is given back and is
  * not to be kept, when it has waited longer than `idle` for someone to ask for it, when more than `kept` wait for the
  * same key, and when the scope the pool was made in ends, which closes all that wait then. What is still lent then is
  * closed as it is given back.
  *
  * Nothing looks at what waits but whoever next asks: something that has waited too long is closed then, or with the
  * pool. And nothing here tells whether what was kept still works, which only using it does: see `Lease.reused`.
  *
  * This file is capture checked. To code that is too, what is lent is the lease's (`lease.value`), and the lease the
  * borrower's scope's: neither can be kept beyond that scope. What is opened is of a scope of the pool's own, which no
  * type names: that it lasts as long as any lease of it is the pool's doing, and trusted here.
  */
final class Pool[K, R] private (
    idle: FiniteDuration,
    kept: Int,
    shared: R -> Boolean,
    open: K -> (Scope^, Async^) ?-> R
):
  import Pool.*

  private final class Entry(val value: R, val scope: Scope):
    var since = 0L // when it was given back
    var users = 0 // how many have it at once, of one that is shared
    var sharing = false // it is among those that are lent to many
    var broken = false // one of those who had it did not say to keep it: nobody more is lent it

  // Under the pool's own lock: what waits, the last given back first, what is lent to many at once, and whether the
  // pool is closed.
  private val waiting = HashMap[K, ArrayDeque[Entry]]()
  private val lent = HashMap[K, ArrayDeque[Entry]]()
  private var closed = false

  private def lend(key: K, entry: Entry): Unit =
    entry.sharing = true
    entry.broken = false
    entry.users = 1
    var entries = lent.get(key)
    if entries == null then
      entries = ArrayDeque[Entry]()
      lent.put(key, entries)
    entries.addLast(entry)

  private def unlend(key: K, entry: Entry): Unit =
    val entries = lent.get(key)
    if entries != null then
      entries.remove(entry)
      if entries.isEmpty then lent.remove(key)

  private def close(entry: Entry)(using Async^): Unit =
    try entry.scope.releases.close()
    catch case NonFatal(_) => () // of something nobody uses any longer

  /** One of `key`'s for as long as the scope: one that waits, the last to have been given back, or with none, or with
    * `fresh`, a new one. When the scope ends it is given back to the pool, to be kept if the lease was told so
    * (`keep`), and closed otherwise.
    *
    * Something the pool was made to share is lent to everyone who asks for its key while anyone has it, and is given
    * back when the last of them has given it back. If one of them did not say to keep it, nobody more is lent it, and
    * it is closed when the last has done with it.
    */
  def lease(key: K, fresh: Boolean = false)(using s: Scope^, a: Async^): Lease[R]^{s} =
    var found: Entry | Null = null
    var joined = false
    var stale = List.empty[Entry]
    synchronized {
      if closed then throw new IllegalStateException("The pool is closed")
      val others = if fresh then null else lent.get(key)
      if others != null then
        found = others.peekFirst()
        found.nn.users += 1
        joined = true
      val entries = if joined then null else waiting.get(key)
      if entries != null then
        val now = System.nanoTime()
        // What has waited too long is at the far end.
        while !entries.isEmpty && now - entries.peekLast().since > idle.toNanos do stale = entries.pollLast() :: stale
        if !fresh then found = entries.pollFirst()
        if entries.isEmpty then waiting.remove(key)
      // Under the same lock as it was found: whoever asks next is lent it too.
      val taken = found
      if !joined && taken != null && shared(taken.value) then lend(key, taken)
    }
    stale.foreach(close)
    val reused = found != null
    val entry =
      if found != null then found
      else
        val scope = new Scope()
        try new Entry(open(key)(using scope), scope)
        catch
          case NonFatal(e) =>
            try scope.releases.close()
            catch case NonFatal(released) => if released ne e then e.addSuppressed(released)
            throw e
    if !reused && shared(entry.value) then synchronized(lend(key, entry))
    Scope.bracket(new Leased(entry.value, reused)) { lease =>
      var extra: Entry | Null = entry
      // Of something lent to many: whether this was the last of them, and whether it is still one to keep.
      val last = synchronized {
        if !entry.sharing then true
        else
          entry.users -= 1
          if !lease.kept && !entry.broken then
            entry.broken = true
            unlend(key, entry)
          if entry.users > 0 then false
          else
            if !entry.broken then unlend(key, entry)
            entry.sharing = false
            true
      }
      if !last then extra = null
      else if lease.kept && !entry.broken then
        synchronized {
          if !closed then
            entry.since = System.nanoTime()
            var entries = waiting.get(key)
            if entries == null then
              entries = ArrayDeque[Entry]()
              waiting.put(key, entries)
            entries.addFirst(entry)
            extra = if entries.size > kept then entries.pollLast() else null
        }
      if extra != null then close(extra)
    }

  private final class Leased(val value: R, val reused: Boolean) extends Lease[R]:
    @volatile var kept = false
    def keep(): Unit = kept = true

  private def closeAll()(using Async^): Unit =
    var all = List.empty[Entry]
    synchronized {
      closed = true
      waiting.values().forEach(entries => entries.forEach(entry => all = entry :: all))
      waiting.clear()
    }
    all.foreach(close)

object Pool:

  /** What a pool lends, for as long as the scope it was asked for in. */
  trait Lease[+R]:
    def value: R^{this}

    /** Whether it was used before, and waited in the pool since: where it may have stopped working meanwhile, as a
      * connection its server has closed, and what fails on it may be worth trying again on a `fresh` one.
      */
    def reused: Boolean

    /** Says that it is fit to be used again: it is kept when it is given back. One that is never told so is closed,
      * which is what becomes of one whose user failed, or left it in the middle of something.
      */
    def keep(): Unit

  /** A pool of what `open` opens for a key, for as long as the scope: of each key's, at most `kept` wait at once, and
    * none for longer than `idle`.
    * {{{
    * Pool[Address, Connection](idle = 30.seconds, kept = 4)(address => tcp.connect(address))
    * }}}
    * What `shared` says of may be lent to many at once, as a connection that carries many requests at once is.
    */
  def apply[K, R]: Opening[K, R] = new Opening[K, R]

  /** A pool about to be made: what `Pool[K, R]` is, so that what the opener is made of need not be said with them. */
  final class Opening[K, R] private[Pool] ():
    def apply[C^](idle: FiniteDuration, kept: Int, shared: R -> Boolean = (_: R) => false)(
        open: K ->{C} (s: Scope^, a: Async^) ?->{C} R^{s, a, C}
    )(using
        s: Scope^,
        a: Async^
    ): Pool[K, R]^{s, C} =
      require(kept >= 0, "A pool keeps some, or none")
      // Trusted: what is opened is kept by the pool with its scope, and the opener for as long as the pool.
      val opening = unsafeAssumePure(open).asInstanceOf[K -> (Scope^, Async^) ?-> R]
      Scope.bracket(new Pool[K, R](idle, kept, shared, opening))(_.closeAll())
