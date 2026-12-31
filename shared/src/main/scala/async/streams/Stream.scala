package gears.async.streams

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.BufferedChannel
import gears.async.CancelSignal
import gears.async.Channel
import gears.async.ChannelCancelledException
import gears.async.ChannelClosedException
import gears.async.Future
import gears.async.GearsCancellationException
import gears.async.ReadableChannel
import gears.async.Semaphore
import gears.async.SyncChannel
import gears.async.io.Interface
import gears.async.io.Io

import java.util.concurrent.CancellationException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Flow
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration
import scala.util.Failure
import scala.util.Success
import scala.util.Try
import scala.util.control.NonFatal

import language.experimental.captureChecking
import language.experimental.separationChecking
import caps.unsafe.untrackedCaptures

/** Where a stream's stage puts its elements: applying it to an element (`sink(x)`) emits the element. An emit is
  * performed on its caller's `Async`: it suspends the caller until the element is taken (backpressure), and fails if
  * downstream is gone or failed.
  *
  * A stage emits to its sink serially: no two emits to one sink are under way at once.
  */
@FunctionalInterface
trait Sink[-A]:
  def apply(x: A)(using Async^): Unit

object Sink:
  /** A sink of what `f` does with each element. A function that is given an element and then an `Async` is made anew
    * for each element, for the `Async` to be given to: the stages that every element passes are sinks written out.
    */
  def emitter[A](f: A => Async^ ?=> Unit): Sink[A]^{f} = new Sink[A]:
    def apply(x: A)(using Async^): Unit = f(x)

/** A stage between streams: what `Stream.through` takes. It is a function of the stream before it, which captures `C`,
  * to a stream that captures that one and `C`: `Pipe[Bytes, String, {}]` decodes, and a connection's `writes` is a
  * `Pipe[Bytes, Nothing, {connection}]`. A method of that shape is one (`.through(Text.lines)`).
  */
type Pipe[-A, +B, C^] = (upstream: Stream[A]^) ->{C} Stream[B]^{upstream, C}

sealed trait Stream[+A]:
  this: Stream[A]^ =>

  /** Runs the stream into `downstream` on the caller's `Async`, to its end. A run keeps what it holds to itself: what a
    * stage acquires, it acquires in its `run` and releases before that returns or throws, so a stream holds no state
    * between runs and may be run more than once, and by several runners at once.
    */
  protected def run(downstream: Sink[A]^)(using Async^): Unit

  /** Applies `f` to up to `parallelism` elements at once, each in its own future, and emits the results one at a time,
    * in the order of the elements they are of: a result that is ready before an earlier element's waits for it.
    * Upstream waits while `parallelism` elements are under way, each until its result has been taken, so that it runs
    * no more than that far ahead of downstream.
    *
    * The first failure, of `f` or of downstream, fails the stream at once: upstream and what is still under way are
    * cancelled, and the failure is thrown to the stream's runner. No result of a later element than the one that failed
    * is emitted.
    */
  def parEvalMap(parallelism: Int)[B](f: A ->{this, caps.any} Async^ ?=> B): Stream[B]^{this, f} =
    Stream
      .withEmitter[Stream.Ordered[A]] { emit =>
        // Each element with the turn of the one before it, and its own to hand on: given out here, where the elements
        // come one at a time.
        var before: Future[Unit] = Future.now(Stream.Done)
        for x <- this do
          val turn = Future.Promise[Unit]()
          emit(Stream.Ordered(x, before, turn))
          before = turn.asFuture
      }
      .parRun(parallelism) { (element, emit, async) =>
        val done =
          try
            val y = f(element.value)(using async)
            element.before.await(using async) // fails as an earlier element did
            emit(y)(using async)
            Stream.Done
          catch case e: Throwable => Failure(e)
        element.turn.complete(done) // the next goes on, or fails the same
        done.get
      }

  /** `parEvalMap`, with the results in the order in which they complete: one that is ready is emitted, whatever is
    * still under way. Upstream waits while `parallelism` elements are under way. Fails as `parEvalMap` does.
    */
  def parEvalMapUnordered(parallelism: Int)[B](f: A ->{this, caps.any} Async^ ?=> B): Stream[B]^{this, f} =
    parRun(parallelism)((x, emit, async) => emit(f(x)(using async))(using async))

  /** Performs `f` on up to `parallelism` elements at once, each in its own future, and emits nothing: `sink`, in
    * parallel. Upstream waits while `parallelism` elements are under way. Fails as `parEvalMap` does.
    */
  def parEvalSink(parallelism: Int)(f: A ->{this, caps.any} Async^ ?=> Unit): Stream[Nothing]^{this, f} =
    parRun[Nothing](parallelism)((x, _, async) => f(x)(using async))

  /** Works on up to `parallelism` elements at once, each in its own future, with `out` to emit to: what the futures
    * emit goes downstream one element at a time.
    */
  private[streams] def parRun[B](parallelism: Int)(work: (A, Sink[B]^, Async^) ->{this,
    caps.any} Unit): Stream[B]^{this, work} =
    new Stream[B] {
      protected def run(downstream: Sink[B]^)(using Async^): Unit = Async.group { spawn ?=>
        val permits = Semaphore(parallelism)
        val emitting = Semaphore(1) // one element into downstream at a time, in completion order
        val failure = AtomicReference[Throwable | Null](null)
        // Completed by the first failure, so that the runner need not wait for upstream.
        val failed = Future.Promise[Unit]()

        def fail(e: Throwable): Unit =
          if failure.compareAndSet(null, e) then failed.complete(Failure(e))

        // Once the stream has failed nothing more is begun, taken from upstream or put downstream: the runner's
        // cancellation is on its way, but need not have arrived.
        def check(): Unit =
          val first = failure.get()
          if first != null then throw first

        val out = new Sink[B] {
          def apply(y: B)(using Async^): Unit =
            emitting.withPermit:
              try
                check() // it may have failed while this waited for its turn
                downstream(y)
              catch
                case e: Throwable =>
                  fail(e) // recorded before the turn is given up, so that whoever has it next sees it
                  throw e
        }

        // Upstream runs in a future of its own, so that a failure can cancel it wherever it waits: leaving the group
        // does.
        val upstream = Future {
          Stream.this.run(
            new Sink[A] {
              def apply(x: A)(using async: Async^): Unit =
                check()
                val permit = permits.acquire() // on upstream's own Async: this is the backpressure
                try check() // it may have failed while this waited for the permit
                catch
                  case e: Throwable =>
                    permit.release()
                    throw e
                Future { worker ?=>
                  try
                    check()
                    work(x, out, worker)
                  catch case e: Throwable => fail(e)
                  finally permit.release()
                }(using spawn)
                ()
            }
          )
          // Upstream has ended: every permit back means every element under way is done.
          var held = 0
          while held < parallelism do
            permits.acquire()
            held += 1
        }

        Async.race(upstream, failed.asFuture).awaitResult match
          case Failure(e) =>
            val first = failure.get()
            throw (if first != null then first else e)
          case Success(_) => check()
      }
    }

  /** What `f` makes of each element. `f` is given upstream's `Async`, as whatever sees an element is: it may only
    * compute, or may suspend, to read, write or wait, and is performed one element at a time, upstream waiting while it
    * is. `parEvalMap` is this for several elements at once.
    */
  def map[B](f: A ->{this, caps.any} Async^ ?=> B): Stream[B]^{this, f} = new Stream[B] {
    protected def run(downstream: Sink[B]^)(using Async^): Unit =
      Stream.this.run(new Sink[A] {
        def apply(x: A)(using Async^): Unit = downstream(f(x))
      })
  }

  /** The elements `p` holds of. */
  def filter(p: A ->{this, caps.any} Async^ ?=> Boolean): Stream[A]^{this, p} = new Stream[A] {
    protected def run(downstream: Sink[A]^)(using Async^): Unit =
      Stream.this.run(new Sink[A] {
        def apply(x: A)(using Async^): Unit = if p(x) then downstream(x)
      })
  }

  /** `filter`, for a `for` over a stream with an `if`. */
  def withFilter(p: A ->{this, caps.any} Async^ ?=> Boolean): Stream[A]^{this, p} = filter(x => p(x))

  /** Runs the stream `f` makes of each element into downstream, one at a time, on upstream's `Async`: the inner stream
    * is run to its end, and what it acquired released, before upstream's emit returns, and its failure is upstream's.
    */
  def flatMap[B](f: A ->{this, caps.any} Async^ ?=> Stream[B]^): Stream[B]^{this, f} = new Stream[B] {
    protected def run(downstream: Sink[B]^)(using Async^): Unit =
      Stream.this.run(new Sink[A] {
        def apply(x: A)(using Async^): Unit = f(x).run(downstream)
      })
  }

  /** This stream's elements and then `that`'s: `that` is run once this one has ended, and not at all if it failed, or
    * if downstream wanted no more. With a stream that emits nothing (`Stream.evalSink`) on either side, it is something
    * done before a stream is begun, or after it has ended.
    */
  def ++[B >: A](that: Stream[B]^{this, caps.any}): Stream[B]^{this, that} = new Stream[B] {
    protected def run(downstream: Sink[B]^)(using Async^): Unit =
      Stream.this.run(downstream)
      that.run(downstream)
  }

  /** This stream and `that`, run at once, each in a future of its own, with the elements of both as they come, one at a
    * time. It ends when both have ended, and fails at once if either fails, the other being stopped: `parJoin`, of the
    * two. For a stream that should end with this one, whatever `that` is doing, there is `concurrently`.
    */
  def merge[B >: A](that: Stream[B]^{this, caps.any}): Stream[B]^{this, that} =
    Stream[Stream[B]^{this, that}](this, that).parJoin(2)

  /** This stream again and again, each time it ends, for ever: each time is a run of its own, which acquires and
    * releases what the stream does. It ends only by failing, or by being stopped from downstream (`take`).
    */
  def repeat: Stream[A]^{this} = new Stream[A] {
    protected def run(downstream: Sink[A]^)(using Async^): Unit =
      while true do Stream.this.run(downstream)
  }

  /** This stream as `pipe` makes of it: `s.through(p)` is `p(s)`, written in the order the elements take. */
  def through[B, C^](pipe: Pipe[A, B, C]): Stream[B]^{this, C} = pipe(this)

  /** The first `n` elements. Once downstream has taken the last of them upstream is stopped, where it is: it emits no
    * more, and what it acquired is released.
    */
  def take(n: Long): Stream[A]^{this} = new Stream[A] {
    protected def run(downstream: Sink[A]^)(using Async^): Unit =
      if n > 0 then
        val stop = new Stream.Stop
        var taken = 0L
        try
          Stream.this.run(new Sink[A] {
            def apply(x: A)(using Async^): Unit =
              downstream(x)
              taken += 1
              if taken >= n then throw stop
          })
        catch case s: Stream.Stop if s eq stop => ()
  }

  /** The elements before the first that `p` does not hold of. That one is not emitted: upstream is stopped at it, where
    * it is, and what it acquired is released.
    */
  def takeWhile(p: A ->{this, caps.any} Async^ ?=> Boolean): Stream[A]^{this, p} = new Stream[A] {
    protected def run(downstream: Sink[A]^)(using Async^): Unit =
      val stop = new Stream.Stop
      try
        Stream.this.run(new Sink[A] {
          def apply(x: A)(using Async^): Unit = if p(x) then downstream(x) else throw stop
        })
      catch case s: Stream.Stop if s eq stop => ()
  }

  /** The elements in groups, by what `key` makes of each: a stream of the groups, each its key and the stream of the
    * elements with that key, in the order they came. A group is emitted when the first element of its key comes, and is
    * for one runner, once, beside the others (`parJoin`): the elements of every key come from this one stream, so a
    * group that is not being read holds the others back once `buffer` of its elements are waiting.
    *
    * A group lasts until this stream ends, when each group ends after its last element. If this stream fails, so does
    * each group, after its last element and with the same failure, or with a `ChannelCancelledException` if this one
    * was cancelled. Where it is stopped, as downstream wants no more groups (`take`), those there are end. One whose
    * runner ends before that, wanting no more (`take`, `takeWhile`), is forgotten, with what it had not yet taken: the
    * next element of its key begins a new group.
    *
    * There are at most `maxGroups` groups at once: an element whose key would begin one beyond that is dropped, for a
    * stream whose elements may be refused, as a packet is for a connection its endpoint has no room for. With the
    * groups run `maxGroups` at once (`parJoin`), a new group is then never kept waiting for a runner, which would hold
    * every group back.
    */
  def groupBy[K](
      key: A => Async^ ?=> K,
      buffer: Int = 16,
      maxGroups: Int = Int.MaxValue
  ): Stream[(K, Stream[A])]^{this, key} =
    new Stream[(K, Stream[A])] {
      require(buffer > 0, s"A group has room for an element: $buffer")
      require(maxGroups > 0, s"There is room for a group: $maxGroups")
      protected def run(downstream: Sink[(K, Stream[A])]^)(using Async^): Unit =
        val groups = new java.util.HashMap[K, Stream.Group[A]]() // under its own lock
        // Has each group end, by `end`: its runner still has what waits in it.
        def endAll(end: Channel[A] => Unit): Unit =
          val all = groups.synchronized {
            val left = new java.util.ArrayList(groups.values())
            groups.clear()
            left
          }
          all.forEach(group => end(group.channel))
        try
          Stream.this.run(Sink.emitter { x =>
            val k = key(x)
            var sent = false
            while !sent do
              var fresh = false
              val group = groups.synchronized {
                val known = groups.get(k)
                if known != null then known
                else if groups.size() >= maxGroups then null // no room for another: the element is dropped
                else
                  fresh = true
                  val channel = BufferedChannel[A](buffer)
                  def ended(): Unit = groups.synchronized {
                    val now = groups.get(k) // which may be the group after this one
                    if now != null && (now.channel eq channel) then groups.remove(k): Unit
                  }
                  val made = Stream.Group[A](channel, () => ended())
                  groups.put(k, made)
                  made
              }
              if group == null then sent = true
              else
                try
                  group.channel.send(x) // waits while the group has `buffer` waiting
                  sent = true
                catch case _: ChannelClosedException => () // it ended as this came: the element begins the next
                if fresh && sent then downstream(k -> group.stream)
          })
          endAll(_.close())
        catch
          case stop: Stream.Stop =>
            endAll(_.close())
            throw stop
          case e: Throwable =>
            val failure = Stream.toldOf(e)
            endAll(_.fail(failure))
            throw e
    }

  /** Performs `f` on each element and emits nothing: a stream run for what it does. `f` is given upstream's `Async`,
    * and may suspend: it is performed one element at a time, and upstream waits while it is. `parEvalSink` is this for
    * several elements at once.
    */
  def sink(f: A ->{this, caps.any} Async^ ?=> Unit): Stream[Nothing]^{this, f} = new Stream[Nothing] {
    protected def run(downstream: Sink[Nothing]^)(using Async^): Unit =
      Stream.this.run(new Sink[A] {
        def apply(x: A)(using Async^): Unit = f(x)
      })
  }

  /** This stream, with `that` run beside it, in a future of its own, for what it does: what `that` emits is dropped.
    * The stream ends when this one does, and `that`, if it has not ended, is stopped there; `that` ending first changes
    * nothing. If `that` fails the stream fails at once, wherever this one is, and this one is stopped.
    *
    * This is for a stream that only makes sense while another runs: the requests written to a connection as its replies
    * are read.
    */
  def concurrently[B](that: Stream[B]^{this, caps.any}): Stream[A]^{this, that} = new Stream[A] {
    protected def run(downstream: Sink[A]^)(using async: Async^): Unit = Async.group { spawn ?=>
      // Completed only by `that`'s failure, so that the runner need not wait for this stream to notice it.
      val failed = Future.Promise[Unit]()
      Future {
        try that.run(Sink.emitter(_ => ()))
        catch
          case e: CancellationException => throw e // stopped, as this stream ended
          case e: Throwable             => failed.complete(Failure(e))
      }
      // Run this stream in a future too, so it can be raced for failure with `that`.
      val foreground = Future(Stream.this.run(downstream))

      // either exit will complete the group, cancelling the other stream if needed
      Async.race(foreground, failed.asFuture).awaitResult match
        case Failure(e) => throw e
        case Success(_) => ()
    }
  }

  /** This stream, run ahead of downstream, in a future of its own: what it emits while downstream is busy with an
    * element waits, joined into one element with `join`, and is downstream's next. So a downstream that is slower than
    * the stream is given fewer, larger elements, and one that keeps up is given them as they are: bytes written to a
    * connection go out a write to as many chunks as were made meanwhile.
    * {{{
    * chunks.conflate(64 * 1024, _.size)(_ ++ _)
    * }}}
    * What waits weighs `most` at most, by `weigh`, unless one element alone weighs more: upstream waits while what it
    * has to emit would not fit. If either side fails the stream fails, and the other is stopped.
    */
  def conflate[B >: A](most: Long, weigh: B ->{this, caps.any} Async^ ?=> Long)(
      join: (B, B) => Async^ ?=> B
  ): Stream[B]^{this, weigh, join} =
    new Stream[B] {
      protected def run(downstream: Sink[B]^)(using Async^): Unit = Async.group { spawn ?=>
        val waiting = new Stream.Conflated[B](most, weigh, join)
        Future {
          try
            Stream.this.run(new Sink[A] {
              def apply(x: A)(using Async^): Unit = waiting.put(x)
            })
            waiting.end(null)
          catch
            case e: CancellationException => throw e // stopped, as downstream ended
            case e: Throwable             => waiting.end(e)
        }
        var next = waiting.take()
        while next != Stream.Absent do
          downstream(next.asInstanceOf[B])
          next = waiting.take()
      }
    }

  /** This stream, given `limit` from when it is run to end in: if it has not, it is stopped there, what was acquired
    * for it is released, and the stream fails with a `TimeoutException`. The time is the whole run's, downstream's
    * taking of the elements with it.
    */
  def timeout(limit: FiniteDuration)(using ops: AsyncOperations): Stream[A]^{this} =
    // A wait beside the stream, whose end fails it, and which is stopped when the stream has ended.
    concurrently(
      Stream.sleep(limit) ++ Stream.evalSink(throw new TimeoutException(s"The stream took more than $limit"))
    )

  /** This stream, until `shutdown` is cancelled: it is stopped there, wherever it is, what was acquired for it is
    * released, and the stream ends as one that had no more. A stream that is run after `shutdown` was cancelled is
    * empty. Downstream's taking of an element is stopped with it.
    */
  def until(shutdown: CancelSignal): Stream[A]^{this} = new Stream[A] {
    protected def run(downstream: Sink[A]^)(using Async^): Unit =
      shutdown.interrupts(Stream.this.run(downstream)): Unit
  }

  /** This stream, given `grace` to end in once `shutdown` is cancelled: for a stream that ends of itself when it is, as
    * a server does that then accepts no more and serves those it has to their end. If it has not ended by then it is
    * stopped, as `until(shutdown)` stops it at once.
    */
  def until(shutdown: CancelSignal, grace: FiniteDuration)(using ops: AsyncOperations): Stream[A]^{this} =
    new Stream[A] {
      protected def run(downstream: Sink[A]^)(using Async^): Unit = Async.group { spawn ?=>
        // Completed only when the time is out, so that the stream's own end is the other way this ends.
        val expired = Future.Promise[Unit]()
        Future {
          shutdown.join()
          ops.sleep(math.max(1L, grace.toMillis))
          expired.complete(Success(()))
        }
        val running = Future(Stream.this.run(downstream))
        // Either ends the group, which stops the other.
        Async.race(running, expired.asFuture).awaitResult match
          case Failure(e) => throw e
          case Success(_) => ()
      }
    }

  /** This stream, given `limit` for each element to come in: from when it is run to the first, and from when downstream
    * has taken one to the next. If one has not come by then, the stream is stopped, what was acquired for it is
    * released, and the stream fails with a `TimeoutException`. The time downstream takes over an element is not
    * counted, and neither is how long the stream runs in all (`timeout`).
    *
    * One timer of the backend's is waited on for as long as the stream runs, moved as each element comes.
    */
  def idleTimeout(limit: FiniteDuration)(using io: Io[Interface]): Stream[A]^{this} = new Stream[A] {
    // With a timer of its own each time it is run: it may be run by several at once.
    protected def run(downstream: Sink[A]^)(using Async^): Unit = Stream.this.idleTimeoutOnce(limit).run(downstream)
  }

  private def idleTimeoutOnce(limit: FiniteDuration)(using io: Io[Interface]): Stream[A]^{this} =
    val never = 365L * 24 * 3600 * 1_000_000_000L
    val alarm = Alarm(System.nanoTime() + never)
    val watched = new Stream[A] {
      protected def run(downstream: Sink[A]^)(using Async^): Unit =
        alarm.moveTo(System.nanoTime() + limit.toNanos)
        Stream.this.run(new Sink[A] {
          def apply(x: A)(using Async^): Unit =
            alarm.moveTo(System.nanoTime() + never)
            downstream(x)
            alarm.moveTo(System.nanoTime() + limit.toNanos)
        })
    }
    watched.concurrently(alarm.expiries.sink { _ =>
      // An expiry on its way as the deadline was moved is not one: the time says.
      if System.nanoTime() - alarm.deadline >= 0 then
        throw new TimeoutException(s"The stream had nothing for more than $limit")
    })

  /** This stream, and if it fails, the stream `handler` makes of the failure after it. Only this stream's own failures
    * are handled: one thrown by downstream as it takes an element is downstream's, and neither a cancellation nor a
    * fatal error is handled.
    */
  def handleErrorWith[B >: A](handler: Throwable ->{this, caps.any} Stream[B]^): Stream[B]^{this, handler} =
    new Stream[B] {
      protected def run(downstream: Sink[B]^)(using Async^): Unit =
        val downstreamFailed = AtomicBoolean(false)
        val guarded = new Sink[A] {
          def apply(x: A)(using Async^): Unit =
            try downstream(x)
            catch
              case e: Throwable =>
                downstreamFailed.set(true)
                throw e
        }
        try Stream.this.run(guarded)
        catch
          case NonFatal(e)
              if !downstreamFailed.get() && !e.isInstanceOf[CancellationException] && !e.isInstanceOf[Stream.Stop] =>
            handler(e).run(downstream)
    }

  def foreachDrop(using Async^): Unit =
    run(new Sink[A] {
      def apply(x: A)(using Async^): Unit = ()
    })

  /** Runs the stream within a stage (`Stream.withEmitter`), performing `f` on each element, on upstream's `Async`: what
    * a `for` over a stream does.
    */
  def foreach(f: A ->{this, caps.any} Async^ ?=> Unit)(using Async^): Unit =
    run(new Sink[A] {
      def apply(x: A)(using Async^): Unit = f(x)
    })

  /** Runs the stream in a future, into a channel that is closed when the stream is over. If the stream failed, so does
    * the channel (`Channel.fail`), once its last element was read: a reader knows how the stream ended from its reads
    * alone.
    *
    * The future is cancelled when the `Async.Spawn` it was started in ends: then the channel fails too, with a
    * `ChannelCancelledException`, as the stream was cut short. A reader that wants no more cancels the channel, and the
    * stream is stopped at its next element. The channel is typed for what the stream uses, as it has something to read
    * only while that lasts.
    */
  def runToChannel(using Async.Spawn): ReadableChannel[A]^{this} =
    val handover = SyncChannel[A]()
    Future(Stream.sendAll(this, handover))
    handover.asReadable

  def runToList(using Async^): List[A] =
    val buf = List.newBuilder[A]
    run(new Sink[A] {
      def apply(x: A)(using Async^): Unit = buf += x
    })
    buf.result()

  /** This stream as a publisher of the JDK's (`java.util.concurrent.Flow`), which is Reactive Streams'. Each subscriber
    * has a run of the stream to itself, in a future of the given `Spawn`, which is where the subscriber is called from:
    * the publisher is for use while that `Spawn` lasts. The stream emits an element when the subscriber has asked for
    * it, and is stopped when the subscriber cancels.
    */
  def toPublisher[B >: A](using spawn: Async.Spawn): Flow.Publisher[B]^{this, spawn} = new Flow.Publisher[B]:
    def subscribe(subscriber: Flow.Subscriber[? >: B]): Unit =
      if subscriber == null then throw NullPointerException()
      Subscribed[B](Stream.this, subscriber).start()

object Stream:

  private val Done: Try[Unit] = Success(())

  /** An element with its place among the others: `before` is done when the one before it has been emitted, and `turn`
    * is this one's to complete.
    */
  private final class Ordered[+A](val value: A, val before: Future[Unit], val turn: Future.Promise[Unit])

  /** One of the streams `raceJoin` runs: its future, once it has been begun. */
  /** One of `groupBy`'s groups: the channel its elements wait in, and the stream that reads them, once, and says
    * (`ended`) when its runner is done.
    */
  private final class Group[A](val channel: BufferedChannel[A], ended: () => Unit):
    private val begun = AtomicBoolean(false)
    val stream: Stream[A]^{this} = new Stream[A] {
      protected def run(downstream: Sink[A]^)(using Async^): Unit =
        if !begun.compareAndSet(false, true) then throw new IllegalStateException("A group is run once")
        try
          var open = true
          while open do
            channel.read() match
              case Right(x)                    => downstream(x)
              case Left(Channel.Failed(cause)) => throw cause
              case Left(_)                     => open = false
        finally
          ended()
          channel.cancel() // who still sends to it is told, and begins the next group
    }

  /** What `conflate`'s upstream has emitted and its downstream has not yet taken, joined: one putter's and one taker's.
    */
  private final class Conflated[B](most: Long, weigh: B => Async^ ?=> Long, join: (B, B) => Async^ ?=> B):
    @untrackedCaptures private var held: Any = Absent // what waits, or `Absent` where nothing does
    @untrackedCaptures private var weight = 0L
    @untrackedCaptures private var ended = false
    @untrackedCaptures private var failure: Throwable | Null = null
    // Whoever waits for the other side, to be told when it has moved: the taker for something, or the putter for room.
    @untrackedCaptures private var parked: Future.Promise[Unit] | Null = null

    private def wake(): Future.Promise[Unit] | Null =
      val was = parked
      parked = null
      was

    private def park(): Future.Promise[Unit] =
      val promise = Future.Promise[Unit]()
      parked = promise
      promise

    def put(x: B)(using Async^): Unit =
      val added = weigh(x)
      var placed = false
      while !placed do
        var woken: Future.Promise[Unit] | Null = null
        var wait: Future.Promise[Unit] | Null = null
        var before: Any = Absent // what waited, taken out to be joined with this one
        synchronized {
          if held == Absent then
            held = x
            weight = added
            placed = true
            woken = wake()
          else if weight + added <= most then
            before = held
            held = Absent
          else wait = park()
        }
        if before != Absent then
          // Joined with no lock held, as `join` may wait: whoever comes to take meanwhile finds nothing, and waits.
          val joined = join(before.asInstanceOf[B], x)
          synchronized {
            held = joined
            weight += added
            placed = true
            woken = wake()
          }
        if woken != null then woken.complete(Done)
        if wait != null then wait.asFuture.awaitResult: Unit

    def end(failed: Throwable | Null): Unit =
      val woken = synchronized {
        ended = true
        failure = failed
        wake()
      }
      if woken != null then woken.complete(Done)

    /** What waited, or `Absent` once upstream has ended and nothing does: fails as upstream failed, after what it
      * emitted before that.
      */
    def take()(using Async^): Any =
      var taken: Any = Absent
      var over = false
      while (taken == Absent) && !over do
        var woken: Future.Promise[Unit] | Null = null
        var wait: Future.Promise[Unit] | Null = null
        synchronized {
          if held != Absent then
            taken = held
            held = Absent
            weight = 0L
            woken = wake()
          else if ended then
            if failure != null then throw failure.nn
            over = true
          else wait = park()
        }
        if woken != null then woken.complete(Done)
        if wait != null then wait.asFuture.awaitResult: Unit
      taken

  private final class Racer:
    @untrackedCaptures @volatile var future: Future[Unit] | Null = null
    def cancel(): Unit =
      val f = future
      if f != null then f.cancel()

  /** Thrown through upstream by the stage that has taken all it wants (`take`), and caught by that stage alone. It is
    * an ordinary exception, since it crosses futures (`parEvalMap`'s), and a future completes with nothing else; so a
    * handler of failures (`handleErrorWith`) leaves it alone by name.
    */
  private[streams] final class Stop extends RuntimeException(null, null, false, false)

  /** A stream of what `read` gives each time an element is wanted, as its run emits it. */
  private def reading[A](read: Async^ ?=> A | Absent.type): Stream[A]^{read} = new Stream[A] {
    protected def run(downstream: Sink[A]^)(using Async^): Unit =
      var x = read
      while x != Absent do
        downstream(x.asInstanceOf[A])
        x = read
  }

  /** The stream of what `next` gives, each time it is asked, until it gives `null`: of what is read from somewhere, a
    * connection or a file, a read at a time. `next` is asked when downstream is done with the element before.
    */
  def untilNull[A](next: Async^ ?=> A | Null): Stream[A]^{next} = reading:
    val x = next
    if x == null then Absent else x.asInstanceOf[A]

  /** The stream of no elements. */
  val empty: Stream[Nothing] = new Stream[Nothing] {
    protected def run(downstream: Sink[Nothing]^)(using Async^): Unit = ()
  }

  /** The stream of what `op` gives, each time the stream is run: one element, of something done that may wait. */
  def eval[A](op: Async^ ?=> A): Stream[A]^{op} = new Stream[A] {
    protected def run(downstream: Sink[A]^)(using Async^): Unit = downstream(op)
  }

  /** A stream of nothing that ends `duration` after it is run: a wait, before another stream (`++`), or for as long as
    * another runs beside it (`concurrently`).
    */
  def sleep(duration: FiniteDuration)(using ops: AsyncOperations): Stream[Nothing] = new Stream[Nothing] {
    protected def run(downstream: Sink[Nothing]^)(using Async^): Unit = ops.sleep(duration.toMillis)
  }

  /** A stream that never ends, of the ticks of a clock that are `period` apart, counted from 1, the first a `period`
    * after the stream is run. The clock keeps its time whatever downstream takes over an element: a tick that comes due
    * while the one before is still being taken is emitted late, and those missed altogether are passed over, so the
    * count may skip.
    */
  def ticks(period: FiniteDuration)(using ops: AsyncOperations): Stream[Long] = new Stream[Long] {
    require(period > Duration.Zero, "a tick's period must be positive")
    protected def run(downstream: Sink[Long]^)(using Async^): Unit =
      val start = System.nanoTime()
      var tick = 0L
      while true do
        tick = (System.nanoTime() - start) / period.toNanos + 1 // the next that is not yet due
        val wait = start + tick * period.toNanos - System.nanoTime()
        ops.sleep(math.max(1L, (wait + 999_999) / 1_000_000)) // not before it is due
        downstream(tick)
  }

  /** These streams at once, each run in a future of its own from the start: their elements as they come, one at a time,
    * until every one of them has ended. If one fails the stream fails at once, and the others are stopped. Their
    * elements may be of different types: the stream's are of any of them.
    */
  def merge[A, C^](streams: (Stream[A]^{C})*): Stream[A]^{C} =
    if streams.isEmpty then empty else Stream[Stream[A]^{C}](streams*).parJoin(streams.length)

  /** The stream of this one element. */
  def of[A](a: A): Stream[A] = new Stream[A] {
    protected def run(downstream: Sink[A]^)(using Async^): Unit = downstream(a)
  }

  /** The stream of these elements. */
  def apply[A](xs: A*): Stream[A] = new Stream[A] {
    protected def run(downstream: Sink[A]^)(using Async^): Unit = xs.foreach(downstream(_))
  }

  /** What stands for an element where there is none: that `reading` has read all, or that nothing waits in a
    * `Conflated`.
    */
  private object Absent

  extension [A, C^](streams: Stream[Stream[A]^{C}]^{C})
    /** Runs up to `parallelism` of the streams at once, each in its own future, and emits their elements one at a time,
      * as they come. Fails as `parEvalMap` does.
      */
    def parJoin(parallelism: Int): Stream[A]^{C} =
      streams.parRun(parallelism)((inner, out, async) => inner.run(out)(using async))

    /** Runs up to `parallelism` of the streams at once, each in its own future, and goes on with the first of them to
      * emit: its elements are the stream's, and its end or its failure. When it emits, the others are cancelled, what
      * was acquired for them is released, and no more are begun. A stream that ends having emitted nothing has only
      * made room for the next; if they all do, the stream is empty.
      *
      * A stream that fails before any has emitted fails the stream at once, and the rest are cancelled: one that may
      * fail while another may yet emit handles its failure (`handleErrorWith`).
      */
    def raceJoin(parallelism: Int): Stream[A]^{C} = new Stream[A] {
      protected def run(downstream: Sink[A]^)(using Async^): Unit = Async.group { spawn ?=>
        val permits = Semaphore(parallelism)
        // A map, as a set: racers that end at once each take themselves out, which a `ConcurrentLinkedQueue` does not
        // stand on Scala Native, where two removes at once can spin for ever.
        val begun = ConcurrentHashMap[Racer, Racer]()
        val winner = AtomicReference[Racer | Null](null)
        val upstream = AtomicReference[Future[Unit] | Null](null)
        // How the stream ends: as the winner does, or as the first to fail before there is one, or with nothing
        // when all have ended. Completed once: what comes later is of those being cancelled.
        val outcome = Future.Promise[Unit]()

        def win(racer: Racer): Boolean =
          (winner.get() eq racer) || {
            val won = winner.compareAndSet(null, racer)
            if won then
              val source = upstream.get()
              if source != null then source.cancel()
              begun.values().forEach(other => if other ne racer then other.cancel())
            won
          }

        val source = Future {
          try
            streams.run(
              new Sink[Stream[A]^{C}] {
                def apply(inner: Stream[A]^{C})(using async: Async^): Unit =
                  val permit = permits.acquire() // on upstream's own Async: this is the backpressure
                  if winner.get() != null then
                    permit.release()
                    throw new GearsCancellationException("Another stream has emitted")
                  val racer = Racer()
                  begun.put(racer, racer)
                  racer.future = Future { worker ?=>
                    try
                      inner.run(
                        new Sink[A] {
                          def apply(x: A)(using Async^): Unit =
                            if win(racer) then downstream(x)
                            else throw new GearsCancellationException("Another stream emitted first")
                        }
                      )(using worker)
                      if winner.get() eq racer then outcome.complete(Stream.Done)
                    catch
                      case e: Throwable =>
                        val first = winner.get()
                        if first == null || (first eq racer) then outcome.complete(Failure(e))
                    finally
                      begun.remove(racer)
                      permit.release()
                  }(using spawn)
                  // It may have been begun as another emitted, and missed by that one's cancelling.
                  val first = winner.get()
                  if first != null && (first ne racer) then racer.cancel()
              }
            )
            // Upstream has ended: every permit back means every stream begun has ended.
            var held = 0
            while held < parallelism do
              permits.acquire()
              held += 1
            outcome.complete(Success(())) // with nothing, if none has emitted
          catch case e: Throwable => if winner.get() == null then outcome.complete(Failure(e))
        }
        upstream.set(source)
        if winner.get() != null then source.cancel()

        outcome.asFuture.await // leaving the group cancels what is still under way
      }
    }

  /** The stream of what `emitter` emits, to the sink it is given, each time the stream is run: a stage written as a
    * loop. What it declares is the run's own, kept from one element to the next; another stream is read within it with
    * a `for` (`foreach`), and what follows the `for` is done once that stream has ended.
    *
    * An emit throws when downstream has failed, and also when it wants no more (`take`): what `emitter` catches it must
    * throw again, so it catches the failures it means to, by their type, and never all of them.
    */
  def withEmitter[A](emitter: (a: Async^) ?=> Sink[A]^ ->{a, caps.any} Unit): Stream[A]^{emitter} = new Stream[A] {
    protected def run(downstream: Sink[A]^)(using Async^): Unit =
      emitter(downstream)
  }

  /** The stream `body` makes of what it opens, in a scope that each run of it opens, and ends when the run is over: the
    * stream of what a file reads, of a connection's work. Only what that stream emits comes out of it.
    * {{{
    * Stream.scoped(file.open(path).reads)
    * }}}
    */
  def scoped[A, C^](body: (s: Scope.Of[C]^, a: Async^) ?->{C} Stream[A]^{s, a, C}): Stream[A]^{C} =
    withEmitter[A](emit => Scope.run[C](body.foreach(y => emit(y))))

  /** A stream that does `op` each time it is run, and emits nothing: something done before a stream or after it (`++`),
    * or beside one (`merge`, `concurrently`). `op` may wait, and may read another stream to its end with a `for`
    * (`foreach`), keeping what it likes of it in its own variables.
    */
  def evalSink(op: Async^ ?=> Unit): Stream[Nothing]^{op} = new Stream[Nothing] {
    protected def run(downstream: Sink[Nothing]^)(using Async^): Unit =
      op
  }

  /** Sends each element to `ch`, waiting while it has no room for one, and then closes it, which is how its reader
    * (`fromChannel`) knows the stream has ended once it has read all of it; emits nothing. If the stream fails, so does
    * the channel (`Channel.fail`), and if it is cancelled, the channel fails with a `ChannelCancelledException`: its
    * reader has what was sent, and then the failure.
    */
  def toChannel[A](ch: Channel[A])(upstream: Stream[A]^): Stream[Nothing]^{upstream} =
    evalSink(sendAll(upstream, ch))

  /** Sends what `stream` emits to `ch`, and ends it as the stream ends. */
  private def sendAll[A](stream: Stream[A]^, ch: Channel[A])(using Async^): Unit =
    try
      stream.foreach(ch.send(_))
      ch.close()
    catch
      case e: Throwable =>
        ch.fail(toldOf(e))
        throw e

  /** What the reader of a channel is told where its sender ended with `e`. A cancellation is the sender's own: a reader
    * that failed with it would be taken to be cancelled itself.
    */
  private def toldOf(e: Throwable): Throwable =
    if e.isInstanceOf[CancellationException] then ChannelCancelledException() else e

  /** A publisher of the JDK's (`java.util.concurrent.Flow`) as a stream. Each run of the stream subscribes, asks for
    * `buffer` elements, and for as many again as the stream has taken: so the publisher runs ahead of the stream by up
    * to `buffer` elements. When the stream stops before the publisher has ended, the subscription is cancelled, and
    * each element the publisher sent that the stream did not take is given to `dropped`, on whichever side holds it.
    */
  def fromPublisher[A](
      publisher: Flow.Publisher[A],
      buffer: Int = 64,
      dropped: A => Unit = (_: A) => ()
  ): Stream[A]^{dropped} =
    require(buffer > 0, "a publisher is asked for at least one element at a time")
    withEmitter: emit =>
      val inbox = Inbox[A](buffer, dropped)
      publisher.subscribe(inbox)
      try inbox.drain(emit(_))
      finally inbox.cancel()

  /** The stream of what is read from `ch`, until it is closed (as by `toChannel`) and all that was sent is read. If the
    * channel failed, the stream does, with the same failure, after what was sent. If it is cancelled before all was
    * read, the stream fails with a `ChannelCancelledException`, as it is not all there.
    */
  def fromChannel[A](ch: ReadableChannel[A]): Stream[A] = reading:
    ch.read() match
      case Right(value)                => value
      case Left(Channel.Closed)        => Absent
      case Left(Channel.Failed(cause)) => throw cause
      case Left(Channel.Cancelled)     => throw ChannelCancelledException()
