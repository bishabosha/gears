package gears.async.streams

import gears.async.Async
import gears.async.Future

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
    awaited: K -> Boolean,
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
  // Keys of which one is being opened, that others who ask wait for, and those whose last was not one to share.
  private val opening = HashMap[K, Future.Promise[Unit]]()
  private val alone = java.util.HashSet[K]()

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
    *
    * Where the pool was told that a key's may be shared (`awaited`), whoever asks while the first of them is being
    * opened waits for it, and is lent it if it is shared: so that many who ask at once, of a key nothing is open for,
    * have the one between them. If it is not shared, or failed to open, each opens their own, and nobody waits for that
    * key again until one of its own is shared.
    */
  def lease(key: K, fresh: Boolean = false)(using s: Scope^, a: Async^): Lease[R]^{s} =
    var found: Entry | Null = null
    var joined = false
    var mine: Future.Promise[Unit] | Null = null // what those who ask meanwhile wait for, if this one opens
    var looking = true
    while looking do
      var stale = List.empty[Entry]
      var first: Future.Promise[Unit] | Null = null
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
        if taken == null && !fresh && !alone.contains(key) && awaited(key) then
          first = opening.get(key)
          if first == null then
            val promise = Future.Promise[Unit]()
            opening.put(key, promise)
            mine = promise
      }
      stale.foreach(close)
      val before = first
      if before == null then looking = false
      else before.asFuture.awaitResult: Unit
    val reused = found != null
    val told = mine
    // Under the lock, when the one others wait for has opened, or has not: they are lent it from here on, or are not.
    def opened(entry: Entry | Null): Unit =
      synchronized {
        if entry != null && shared(entry.value) then
          lend(key, entry)
          alone.remove(key)
        else if entry != null then alone.add(key)
        if told != null then opening.remove(key)
      }
      if told != null then told.complete(scala.util.Success(()))
    val entry =
      if found != null then found
      else
        val scope = new Scope()
        val made =
          try new Entry(open(key)(using scope), scope)
          catch
            case e: Throwable =>
              opened(null)
              if NonFatal(e) || e.isInstanceOf[java.util.concurrent.CancellationException] then
                try scope.releases.close()
                catch case NonFatal(released) => if released ne e then e.addSuppressed(released)
              throw e
        opened(made)
        made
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
    * What `shared` says of may be lent to many at once, as a connection that carries many requests at once is. A key
    * that `awaited` says of is one whose things may be shared, which is known of each only once it is open: those who
    * ask for one while its first is being opened wait to see.
    */
  def apply[K, R]: Opening[K, R] = new Opening[K, R]

  /** A pool about to be made: what `Pool[K, R]` is, so that what the opener is made of need not be said with them. */
  final class Opening[K, R] private[Pool] ():
    def apply[C^](
        idle: FiniteDuration,
        kept: Int,
        shared: R -> Boolean = (_: R) => false,
        awaited: K -> Boolean = (_: K) => false
    )(
        open: K ->{C} (s: Scope^, a: Async^) ?->{C} R^{s, a, C}
    )(using
        s: Scope^,
        a: Async^
    ): Pool[K, R]^{s, C} =
      require(kept >= 0, "A pool keeps some, or none")
      // Trusted: what is opened is kept by the pool with its scope, and the opener for as long as the pool.
      val opening = unsafeAssumePure(open).asInstanceOf[K -> (Scope^, Async^) ?-> R]
      Scope.bracket(new Pool[K, R](idle, kept, shared, awaited, opening))(_.closeAll())
