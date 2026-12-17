package gears.async.streams

import gears.async.Async
import gears.async.Future

import java.util.ArrayDeque
import java.util.HashMap
import java.util.concurrent.CancellationException
import scala.annotation.tailrec
import scala.collection.mutable.Buffer
import scala.concurrent.duration.FiniteDuration
import scala.util.Success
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

  /** What the pool knows of a key. All of it is under the pool's lock. */
  private final class Slot:
    private val waiting = ArrayDeque[Entry]() // what nobody has, the last given back first
    private val lent = ArrayDeque[Entry]() // what some have, of what has room for many, the first lent first
    var opening: Future.Promise[Unit] | Null = null // one is being opened, that others who ask wait for
    var alone = false // the last opened was for one borrower: nobody waits for the next

    /** Whether there is nothing in it, and so no reason to keep it. */
    def spare: Boolean = waiting.isEmpty && lent.isEmpty && opening == null && !alone

    /** What has waited for longer than it may, taken out to be closed: it is at the far end. */
    def stale(now: Long): List[Entry] =
      var found = List.empty[Entry]
      while !waiting.isEmpty && now - waiting.peekLast().since > idle.toNanos do found = waiting.pollLast() :: found
      found

    /** All that waits, taken out into `all` to be closed. */
    def drain(all: Buffer[Entry]): Unit =
      waiting.forEach(all += _)
      waiting.clear()

    /** One to have: one that others have and that has room, or else the last to have been given back. */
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

    /** One that was opened, which whoever opened it has: others are lent it too, if it has room for them. */
    def add(entry: Entry): Unit =
      entry.users = 1
      alone = capacity(entry.value) <= 1
      if !alone then lent.addLast(entry)

    /** One is given back by one who had it, who said to keep it or did not: nobody more is lent what is not kept. */
    def unlend(entry: Entry, keep: Boolean): Unit =
      entry.users -= 1
      if !keep then entry.broken = true
      if entry.broken || entry.users == 0 then lent.remove(entry): Unit

    /** One that nobody has waits for whoever next asks. What is then one too many is taken out, to be closed. */
    def rest(entry: Entry, now: Long): Entry | Null =
      entry.since = now
      waiting.addFirst(entry)
      if waiting.size > kept then waiting.pollLast() else null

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

  /** What asking for one of `key`'s comes to: one to have, a wait for one that is being opened, or leave to open one.
    * With it, what had waited too long, to be closed.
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
        // Those who ask from here wait for this one.
        val promise = Future.Promise[Unit]()
        slotOf(key).opening = promise
        Open(promise)
    if slot != null && slot.spare then slots.remove(key)
    (made, stale)
  }

  /** One of `key`'s to have, or leave to open one: after any wait for one that was being opened. */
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

  /** One has opened (`entry`), or has not: those who waited for it (`told`) are lent it from here on, or are not. */
  private def opened(key: K, entry: Entry | Null, told: Future.Promise[Unit] | Null): Unit =
    synchronized {
      if entry != null then slotOf(key).add(entry)
      if told != null then
        // The record was made for this to be waited on, and may have nothing else in it.
        val slot = slots.get(key)
        slot.opening = null
        if slot.spare then slots.remove(key)
    }
    if told != null then told.complete(Success(()))

  /** A new one of `key`'s, in a scope of its own. */
  private def make(key: K, told: Future.Promise[Unit] | Null)(using Async^): Entry =
    val scope = new Scope()
    val entry =
      try new Entry(open(key)(using scope), scope)
      catch
        case e: Throwable =>
          opened(key, null, told)
          if NonFatal(e) || e.isInstanceOf[CancellationException] then
            try scope.releases.close()
            catch case NonFatal(released) => if released ne e then e.addSuppressed(released)
          throw e
    opened(key, entry, told)
    entry

  /** `entry` is given back by one who had it. What is to be closed for it, if anything: itself, by the last to have it,
    * if one of them would not keep it, or the one too many that waits.
    */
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
    val (entry, reused) = find(key, fresh) match
      case found: Entry => (found, true)
      case open: Open   => (make(key, open.told), false)
    Scope.bracket(new Leased(entry.value, reused)) { lease =>
      val extra = giveBack(key, entry, lease.kept)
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
          slot.drain(buf)
    }
    buf.foreach(close)

object Pool:

  /** One is being opened, and whoever asked waits for it. */
  private final class Wait(val on: Future.Promise[Unit])

  /** Whoever asked opens one: and tells those who wait for it meanwhile (`told`), if any may. */
  private final class Open(val told: Future.Promise[Unit] | Null)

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
