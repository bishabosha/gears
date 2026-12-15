package gears.async.streams

import gears.async.Async
import gears.async.Future

import java.util.concurrent.CancellationException
import java.util.concurrent.Flow
import scala.collection.mutable.ArrayBuffer
import scala.util.Success

import language.experimental.captureChecking

/** A stream's subscription, behind `Stream.toPublisher`: streams as publishers of the JDK's
  * `java.util.concurrent.Flow`, and those as streams (`Stream.fromPublisher`), which is what Reactive Streams
  * specifies, and how a stream meets the libraries that speak it.
  *
  * A subscriber says how many elements it will take, and a publisher sends no more than that. A stream as a publisher
  * waits, where it emits, until it has been asked for the element. A publisher as a stream is asked for `buffer`
  * elements, and for as many again as the stream has taken, so no more than `buffer` are ever waiting.
  */
private[streams] final class Subscribed[A](stream: Stream[A]^, subscriber: Flow.Subscriber[? >: A])
    extends Flow.Subscription:
  private var demand = 0L
  private var cancelled = false
  private var refused: Throwable | Null = null // a request that the rules do not allow, which ends the subscription
  private var waiter: Future.Promise[Unit] | Null = null
  private val assigned = Future.Promise[Unit]()
  @volatile private var run: Future[Unit] | Null = null

  private def wake(promise: Future.Promise[Unit] | Null): Unit =
    if promise != null then promise.complete(Success(()))

  /** What the subscriber does with a signal is its own: if it fails, the subscription is over, with no more said. */
  private inline def signal(inline op: Unit): Unit =
    try op
    catch
      case e: Throwable =>
        synchronized { cancelled = true }
        throw e

  private def awaitDemand()(using Async^): Unit =
    var asked = false
    while !asked do
      var wait: Future.Promise[Unit] | Null = null
      synchronized:
        if cancelled || refused != null then throw CancellationException()
        if demand > 0 then
          demand -= 1
          asked = true
        else
          wait = Future.Promise()
          waiter = wait
      if wait != null then wait.await

  def start()(using Async.Spawn): Unit =
    run = Future:
      assigned.await
      try
        signal(subscriber.onSubscribe(this))
        stream.evalSink { x =>
          awaitDemand()
          signal(subscriber.onNext(x))
        }.foreachDrop
        if !synchronized(cancelled || refused != null) then subscriber.onComplete()
      catch
        case e: Throwable =>
          val (stopped, failure) = synchronized((cancelled, refused))
          if !stopped then subscriber.onError(if failure != null then failure else e)
    assigned.complete(Success(()))

  def request(n: Long): Unit =
    if n <= 0 then
      val woken = synchronized:
        if refused == null then
          refused = IllegalArgumentException(s"a subscriber asked for $n elements: it must ask for at least one (3.9)")
        val w = waiter
        waiter = null
        w
      wake(woken)
      val running = run
      if running != null then running.cancel()
    else
      val woken = synchronized:
        demand = if demand + n < 0 then Long.MaxValue else demand + n
        val w = waiter
        waiter = null
        w
      wake(woken)

  def cancel(): Unit =
    val woken = synchronized:
      cancelled = true
      val w = waiter
      waiter = null
      w
    wake(woken)
    val running = run
    if running != null then running.cancel()

/** What a publisher has sent and the stream has not yet taken: a subscriber, which never waits. */
private[streams] final class Inbox[A](buffer: Int, dropped: A => Unit) extends Flow.Subscriber[A]:
  private var waiting = new ArrayBuffer[A](buffer)
  private var subscription: Flow.Subscription | Null = null
  private var ended = false
  private var failure: Throwable | Null = null
  private var cancelled = false
  private var taker: Future.Promise[Unit] | Null = null

  private def wake(): Unit =
    val woken = synchronized:
      val t = taker
      taker = null
      t
    if woken != null then woken.complete(Success(()))

  def onSubscribe(s: Flow.Subscription): Unit =
    if s == null then throw NullPointerException()
    val mine = synchronized:
      if subscription != null || cancelled then false
      else
        subscription = s
        true
    if mine then s.request(buffer) else s.cancel()

  def onNext(x: A): Unit =
    if x == null then throw NullPointerException()
    val kept = synchronized:
      if !cancelled then waiting += x
      !cancelled
    if kept then wake() else dropped(x)

  def onError(e: Throwable): Unit =
    if e == null then throw NullPointerException()
    synchronized:
      failure = e
      ended = true
    wake()

  def onComplete(): Unit =
    synchronized { ended = true }
    wake()

  /** The stream wants no more: the publisher is told, and what was waiting is dropped. */
  def cancel(): Unit =
    val (s, left) = synchronized:
      cancelled = true
      val left = waiting
      waiting = new ArrayBuffer[A](0)
      (subscription, left)
    if s != null then s.cancel()
    left.foreach(dropped)

  /** Takes every element to the end, and throws what it ended with. */
  inline def drain(inline each: A => Unit)(using Async): Unit =
    var empty = new ArrayBuffer[A](buffer)
    var more = true
    while more do
      var elements: ArrayBuffer[A] | Null = null
      var wait: Future.Promise[Unit] | Null = null
      synchronized:
        if waiting.nonEmpty then
          elements = waiting
          waiting = empty
        else if ended then more = false
        else
          wait = Future.Promise()
          taker = wait
      if wait != null then wait.await
      else if elements != null then
        val taken = elements.nn
        var i = 0
        try
          while i < taken.size do
            each(taken(i))
            i += 1
        catch
          case e: Throwable =>
            // Stopped at one of those it took: the ones after it go no further.
            i += 1
            while i < taken.size do
              dropped(taken(i))
              i += 1
            throw e
        // Asked for as many again as were taken, now that there is room for them.
        val s = synchronized(subscription)
        if s != null then s.request(taken.size)
        taken.clear()
        empty = taken
    val e = synchronized(failure)
    if e != null then throw e
