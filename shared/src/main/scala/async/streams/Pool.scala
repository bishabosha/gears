package gears.async.streams

import gears.async.Async
import gears.async.Future

import java.util.ArrayDeque
import java.util.HashMap
import scala.collection.mutable.Buffer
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
    capacity: R -> Int,
    awaited: K -> Boolean,
    open: K -> (Scope^, Async^) ?-> R
):
  import Pool.*

  private final class Entry(val value: R, val scope: Scope):
    var users = 0 // how many have it now
    var since = 0L // when the last of them gave it back
    var broken = false // one of those who had it did not say to keep it: nobody more is lent it

    /** Whether one more may have it, beside those who do. */
    def room: Boolean = !broken && users < capacity(value)

  /** What the pool knows of a key. */
  private final class Slot:
    val idle = ArrayDeque[Entry]() // what nobody has, the last given back first
    val busy = ArrayDeque[Entry]() // what some have, of what has room for many, the first lent first
    var opening: Future.Promise[Unit] | Null = null // one is being opened, that others who ask wait for
    var alone = false // the last opened was for one borrower: nobody waits for the next
    def spare: Boolean = idle.isEmpty && busy.isEmpty && opening == null && !alone

  // Under the pool's own lock.
  private val slots = HashMap[K, Slot]()
  private var closed = false

  /** The record of `key`, made if there is none: for something to be put in it. Under the lock. */
  private def slotOf(key: K): Slot =
    var slot = slots.get(key)
    if slot == null then
      slot = Slot()
      slots.put(key, slot)
    slot

  private def close(entry: Entry)(using Async^): Unit =
    try entry.scope.releases.close()
    catch case NonFatal(_) => () // of something nobody uses any longer

  /** One of `key`'s for as long as the scope: one that others have and that has room for one more, or one that waits,
    * the last to have been given back, or with neither, or with `fresh`, a new one. When the scope ends it is given
    * back to the pool, to be kept if the lease was told so (`keep`), and closed otherwise.
    *
    * Something with room for many is lent to those who ask for its key while anyone has it, as many as it has room for,
    * and waits in the pool again when the last of them has given it back. If one of them did not say to keep it, nobody
    * more is lent it, and it is closed when the last has done with it.
    *
    * Where the pool was told that a key's may have room for many (`awaited`), whoever asks while one is being opened
    * waits for it, and is lent it if it has room: so that many who ask at once, of a key nothing is open for, have the
    * one between them. If it is for one borrower, or failed to open, each opens their own, and nobody waits for that
    * key again until one of its own has room for many.
    */
  def lease(key: K, fresh: Boolean = false)(using s: Scope^, a: Async^): Lease[R]^{s} =
    var found: Entry | Null = null
    var mine: Future.Promise[Unit] | Null = null // what those who ask meanwhile wait for, if this one opens
    var looking = true
    while looking do
      var stale = List.empty[Entry]
      var first: Future.Promise[Unit] | Null = null
      synchronized {
        if closed then throw new IllegalStateException("The pool is closed")
        val slot = slots.get(key)
        if slot != null then
          val now = System.nanoTime()
          // What has waited too long is at the far end.
          while !slot.idle.isEmpty && now - slot.idle.peekLast().since > idle.toNanos do
            stale = slot.idle.pollLast() :: stale
          if !fresh then
            val lent = slot.busy.iterator()
            while found == null && lent.hasNext do
              val entry = lent.next()
              if entry.room then found = entry
            if found == null then
              val waited = slot.idle.pollFirst()
              found = waited
              if waited != null && capacity(waited.value) > 1 then slot.busy.addLast(waited)
        val taken = found
        if taken != null then taken.users += 1
        else if !fresh && awaited(key) && (slot == null || !slot.alone) then
          first = if slot == null then null else slot.opening
          if first == null then
            val promise = Future.Promise[Unit]()
            slotOf(key).opening = promise
            mine = promise
        if slot != null && slot.spare then slots.remove(key)
      }
      stale.foreach(close)
      val before = first
      if before == null then looking = false
      else before.asFuture.awaitResult: Unit
    val reused = found != null
    val told = mine
    // Under the lock, when one has opened, or has not: those who waited for it are lent it from here on, or are not.
    def opened(entry: Entry | Null): Unit =
      synchronized {
        if entry != null then
          // Kept in the record either way: as what has room for more, or as a key nobody waits for again.
          val slot = slotOf(key)
          entry.users = 1
          slot.alone = capacity(entry.value) <= 1
          if !slot.alone then slot.busy.addLast(entry)
          if told != null then slot.opening = null
        else if told != null then
          // The record was made for this to be waited on, and may have nothing else in it.
          val slot = slots.get(key)
          slot.opening = null
          if slot.spare then slots.remove(key)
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
      // Whether it is closed here: by the last to have it, if one of them would not keep it, or it is one too many.
      val extra: Entry | Null = synchronized {
        entry.users -= 1
        if !lease.kept then entry.broken = true
        var closing: Entry | Null = null
        // It is in a record only if it had room for more, and nobody more is lent it from here.
        val slot = slots.get(key)
        if slot != null && (entry.broken || entry.users == 0) then slot.busy.remove(entry): Unit
        if entry.users == 0 && !entry.broken && !closed && kept > 0 then
          val into = if slot != null then slot else slotOf(key)
          entry.since = System.nanoTime()
          into.idle.addFirst(entry)
          if into.idle.size > kept then closing = into.idle.pollLast()
        else
          if entry.users == 0 then closing = entry
          if slot != null && slot.spare then slots.remove(key): Unit
        closing
      }
      if extra != null then close(extra)
    }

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
          slot.idle.forEach(buf += _)
          slot.idle.clear()
    }
    buf.foreach(close)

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
    * `capacity` is how many may have a thing at once: one, unless it says more, as of a connection that carries many
    * requests at once. It is asked each time the thing might be lent, and less than one is none more. A key that
    * `awaited` says of is one whose things may have room for many, which is known of each only once it is open: those
    * who ask for one while one is being opened wait to see.
    */
  def apply[K, R](
      idle: FiniteDuration,
      kept: Int,
      capacity: R -> Int = (_: R) => 1,
      awaited: K -> Boolean = (_: K) => false
  )[C^](
      open: K ->{C} (s: Scope^, a: Async^) ?->{C} R^{s, a, C}
  )(using
      s: Scope^,
      a: Async^
  ): Pool[K, R]^{s, C} =
    require(kept >= 0, "negative pool size")
    // Trusted: what is opened is kept by the pool with its scope, and the opener for as long as the pool.
    val opening = unsafeAssumePure(open).asInstanceOf[K -> (Scope^, Async^) ?-> R]
    Scope.bracket(new Pool[K, R](idle, kept, capacity, awaited, opening))(_.closeAll())
