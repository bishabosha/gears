package gears.async

import java.util.concurrent.ConcurrentLinkedQueue

import internal.{IntField, static}

/** A semaphore that manages a number of grants. One can wait to obtain a grant (with [[acquire]]) and return it to the
  * semaphore (with [[release]]).
  *
  * @param initialValue
  *   the initial counter of this semaphore
  */
class Semaphore(initialValue: Int) extends Async.Source[Semaphore.Guard]:
  self =>
  @volatile private var value: Int = initialValue
  private val waiting = ConcurrentLinkedQueue[Listener[Semaphore.Guard]]()

  override def onComplete(k: Listener[Semaphore.Guard]): Unit =
    if k.acquireLock() then // if k is gone, we are done
      if Semaphore.Value.getAndDecrement(this) > 0 then
        // we got a ticket
        k.complete(guard, this)
      else
        // no ticket -> add to queue and reset value (was now negative - unless concurrently increased)
        k.releaseLock()
        waiting.add(k)
        guard.release()

  override def dropListener(k: Listener[Semaphore.Guard]): Unit = waiting.remove(k)

  override def poll(k: Listener[Semaphore.Guard]): Boolean =
    if !k.acquireLock() then return true
    val success = takeIfPositive()
    if success then k.complete(guard, self) else k.releaseLock()
    success

  override def poll(): Option[Semaphore.Guard] =
    if takeIfPositive() then Some(guard) else None

  /** Takes a grant if there is one: whether it did. */
  private def takeIfPositive(): Boolean =
    var current = Semaphore.Value.get(this)
    while current > 0 && !Semaphore.Value.compareAndSet(this, current, current - 1) do
      current = Semaphore.Value.get(this)
    current > 0

  /** Gives back a grant that is owed, if one is: whether none was, and the count is left as it is. */
  private def nothingOwed(): Boolean =
    var current = Semaphore.Value.get(this)
    while current < 0 && !Semaphore.Value.compareAndSet(this, current, current + 1) do
      current = Semaphore.Value.get(this)
    current >= 0

  /** Decrease the number of grants available from this semaphore, possibly waiting if none is available.
    *
    * @param a
    *   the async capability used for waiting
    */
  inline def acquire()(using Async): Semaphore.Guard =
    this.awaitResult // do not short-circuit because cancellation should be considered first

  private object guard extends Semaphore.Guard:
    /** Increase the number of grants available to this semaphore, possibly waking up a waiting [[acquire]].
      */
    def release(): Unit =
      // if value is < 0, a ticket is missing anyway -> do nothing now
      if nothingOwed() then
        // we kept the ticket for now

        var listener = waiting.poll()
        while listener != null && !listener.completeNow(guard, self) do listener = waiting.poll()
        // if listener not null, then we quit because listener was completed -> ticket is reused -> we are done

        // if listener is null, return the ticket by incrementing, then recheck waiting queue (if incremented to >0)
        if listener == null && Semaphore.Value.getAndIncrement(self) >= 0 then
          listener = waiting.poll()
          if listener != null then // if null now, we are done
            onComplete(listener)

object Semaphore:
  @static private val Value = IntField[Semaphore]("value")(_.value, _.value = _)

  /** A guard that marks a single usage of the [[Semaphore]]. Implements [[java.lang.AutoCloseable]] so it can be used
    * as a try-with-resource (e.g. with [[scala.util.Using]]).
    */
  trait Guard extends java.lang.AutoCloseable:
    /** Release the semaphore, must be called exactly once. */
    def release(): Unit

    final def close() = release()
