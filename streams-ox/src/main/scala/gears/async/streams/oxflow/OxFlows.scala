package gears.async.streams.oxflow

import gears.async.Async
import gears.async.ChannelClosedException
import gears.async.Future
import gears.async.Region
import gears.async.streams.Stream
import gears.async.uninterruptible

import java.util.concurrent.CancellationException
import scala.collection.mutable.ArrayBuffer
import scala.util.Success

import ox.flow.Flow

/** Gears' streams and Ox's flows, each as the other.
  *
  * Each runs where its own library runs it: a stream in a future of gears', a flow on a thread of its own, as Ox's
  * flows are run on threads. Nothing of gears' suspends beneath a frame of Ox's, and no stage of Ox's is entered from a
  * thread other than the one that runs its flow, which each library asks of its own.
  *
  * What one emits is handed to the other. As `toFlow` and `toStream` it is an element at a time, and the one that emits
  * waits until the other has taken it, so neither runs ahead of the other. With a `buffer`, the one that emits goes on
  * until that many elements are waiting, and the other takes all that are waiting at once: no element waits for others
  * to come, so a slow one is no later than it would be, and where elements come quickly few of them cost a change of
  * thread. What is waiting when the other stops is dropped, to a function of the caller's if one is given.
  *
  * The one that is converted ends as the other does: when the other has taken all it wants, fails, or is cancelled or
  * interrupted, it is stopped, and what it held is released before the other goes on.
  */
private[oxflow] object Handoff:
  /** How a run ended, after its elements: with the failure that ended it, if one did. */
  final class Ended(val cause: Throwable | Null)

  /** An element of a stream with what was acquired for it, leased until the other side is done with the element. */
  final class Leased[+A](val value: A, val region: Region)

/** The elements on their way from one runner to one other, at most `buffer` waiting, or with `buffer` zero one that its
  * giver waits with. Either waits in the `Async` it is in.
  */
private[oxflow] final class Handoff[A](buffer: Int, dropped: A => Async ?=> Unit):
  import Handoff.Ended

  private val most = buffer.max(1)
  private var waiting = new ArrayBuffer[A](most)
  private var ended: Ended | Null = null
  private var closed = false
  private var giver: Future.Promise[Unit] | Null = null // completed when there is room, or when the element is taken
  private var taker: Future.Promise[Unit] | Null = null // completed when there is something to take

  private def wake(promise: Future.Promise[Unit] | Null): Unit =
    if promise != null then promise.complete(Success(()))

  // What a taker that was waiting has been given, and the buffer it left to be given it in.
  private var handed: ArrayBuffer[A] | Null = null
  private var spare: ArrayBuffer[A] | Null = null

  /** Hands over `x`: to the taker if it is waiting, or when there is room for it. Fails once the taker has closed this.
    */
  def give(x: A)(using Async): Unit =
    var placed = false
    while !placed do
      var wait: Future.Promise[Unit] | Null = null
      var woken: Future.Promise[Unit] | Null = null
      var refused = false
      synchronized:
        if closed then refused = true
        else if taker != null then
          val elements = spare.nn
          elements += x
          handed = elements
          spare = null
          woken = taker
          taker = null
          placed = true
        else if waiting.size < most then
          waiting += x
          placed = true
          if buffer <= 0 then
            wait = Future.Promise()
            giver = wait
        else
          wait = Future.Promise()
          giver = wait
      if refused then
        dropped(x)
        throw ChannelClosedException()
      wake(woken)
      if wait != null then
        try wait.await
        catch
          case e: Throwable =>
            // Stopped while it waited: with the element still in hand, unless it is already among those waiting.
            if !placed then dropped(x)
            throw e
    if buffer <= 0 && synchronized(closed) then throw ChannelClosedException()

  /** Ends what is handed over, after the elements that are waiting. */
  def end(cause: Throwable | Null): Unit =
    val woken = synchronized:
      ended = Ended(cause)
      val t = taker
      taker = null
      t
    wake(woken)

  /** No more is wanted: the giver fails where it is, or at its next element, and what was waiting is dropped. */
  def close()(using Async): Unit =
    var left: ArrayBuffer[A] | Null = null
    var first: ArrayBuffer[A] | Null = null
    val woken = synchronized:
      closed = true
      first = handed
      handed = null
      left = waiting
      waiting = new ArrayBuffer[A](0)
      val g = giver
      giver = null
      g
    wake(woken)
    if first != null then first.nn.foreach(dropped(_))
    left.nn.foreach(dropped(_))

  /** All that is waiting, once there is something, with `empty` left in its place: or how it ended. */
  private def take(empty: ArrayBuffer[A])(using Async): ArrayBuffer[A] | Ended =
    var result: ArrayBuffer[A] | Ended | Null = null
    while result == null do
      var wait: Future.Promise[Unit] | Null = null
      var woken: Future.Promise[Unit] | Null = null
      synchronized:
        if handed != null then
          result = handed
          handed = null
        else if waiting.nonEmpty then
          result = waiting
          waiting = empty
          woken = giver
          giver = null
        else if ended != null then result = ended
        else
          wait = Future.Promise()
          taker = wait
          spare = empty
      wake(woken)
      if wait != null then wait.await
    result.nn

  /** Takes every element to the end, and throws what it ended with. */
  inline def drain(inline each: A => Unit)(using Async): Unit =
    var empty = new ArrayBuffer[A](most)
    var more = true
    while more do
      take(empty) match
        case end: Ended =>
          if end.cause != null then throw end.cause.nn
          more = false
        case elements: ArrayBuffer[A] @unchecked =>
          var i = 0
          try
            while i < elements.size do
              each(elements(i))
              i += 1
          catch
            case e: Throwable =>
              // Stopped at one of those it took: the ones after it go no further.
              i += 1
              while i < elements.size do
                dropped(elements(i))
                i += 1
              throw e
          elements.clear()
          empty = elements

import Handoff.Leased

extension [A](stream: Stream[A])

  /** This stream as a flow of Ox's. Each run of the flow runs the stream, in a future of its own, for as long as the
    * flow is run.
    *
    * What the stream acquired for an element (`Stream.resource`) is kept until the flow's emit of that element returns,
    * and no longer: Ox's flows have no such notion to extend. A stage of Ox's that keeps an element after its emit has
    * returned, handing it to another thread (`buffer`, `mapPar`), has it once it is released. For those, emit elements
    * that own what they need, and let go of the ones not taken with `dropped`.
    */
  def toFlow(using Async.FromSync.Blocking): Flow[A] = toFlow(0)

  /** This stream as a flow of Ox's, which runs ahead of the flow by up to `buffer` elements. When the flow stops before
    * the stream has ended, the stream is stopped at once, and each element it had emitted that the flow did not take is
    * given to `dropped`, on whichever side holds it: so that what an element owns can be let go.
    */
  def toFlow(buffer: Int, dropped: A => Unit = (_: A) => ())(using Async.FromSync.Blocking): Flow[A] =
    Flow.usingEmit: emit =>
      // On the thread that runs the flow, which is where its elements are to be emitted. The stream's future is
      // this block's: cancelled, and waited for, however the block is left.
      Async.blocking:
        // What the stream acquired for an element is released when its emit returns, which here is as soon as the
        // element is handed over: so it is leased for as long as the flow has the element, or until it is dropped.
        val handoff = Handoff[A | Leased[A]](
          buffer,
          {
            case leased: Leased[A] @unchecked =>
              try dropped(leased.value)
              finally leased.region.unlease()
            case x => dropped(x.asInstanceOf[A])
          }
        )
        Future:
          val root = summon[Async].region // the run's own: an element with another has something acquired for it
          val cause =
            try
              stream.foreach { x =>
                val region = summon[Async].region
                if region == null || (region eq root) then handoff.give(x)
                else
                  region.lease()
                  handoff.give(Leased(x, region))
              }
              null
            catch
              case e: (CancellationException | ChannelClosedException) => throw e
              case e: Throwable                                        => e
          handoff.end(cause)
        try
          handoff.drain {
            case leased: Leased[A] @unchecked =>
              try emit(leased.value)
              finally leased.region.unlease()
            case x => emit(x.asInstanceOf[A])
          }
        finally handoff.close()

extension [A](flow: Flow[A])

  /** This flow as a stream of gears'. Each run of the stream runs the flow, on a thread of its own, for as long as the
    * stream is run.
    */
  def toStream(using Async.FromSync.Blocking): Stream[A] = toStream(0)

  /** This flow as a stream of gears', which runs ahead of the stream by up to `buffer` elements. When the stream stops
    * before the flow has ended, the flow is stopped at once, and each element it had emitted that the stream did not
    * take is given to `dropped`, on whichever side holds it: so that what an element owns can be let go.
    */
  def toStream(buffer: Int, dropped: A => Unit = (_: A) => ())(using Async.FromSync.Blocking): Stream[A] =
    Stream.withEmitter: emit =>
      val handoff = Handoff[A](buffer, x => dropped(x))
      val ended = Future.Promise[Unit]()
      val thread = Thread
        .ofVirtual()
        .unstarted: () =>
          try
            Async.blocking:
              val cause =
                try
                  flow.runForeach(handoff.give(_))
                  null
                catch case e: Throwable => e
              handoff.end(cause)
          catch case e: InterruptedException => ()
          finally ended.complete(Success(()))
      thread.start()
      try handoff.drain(emit(_))
      finally
        // The flow is stopped where it is, if it is still running, and is gone before the stream is.
        handoff.close()
        thread.interrupt()
        uninterruptible(ended.await)
