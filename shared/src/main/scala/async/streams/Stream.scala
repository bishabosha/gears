package gears.async.streams

import gears.async.Async
import gears.async.Future
import gears.async.Channel
import gears.async.Channel.Closed
import gears.async.ReadableChannel
import gears.async.SyncChannel
import gears.async.Semaphore

import java.util.concurrent.CancellationException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import scala.util.Failure
import scala.util.Success
import scala.util.control.NonFatal

/** Where a stream's stage puts its elements. `emit` is performed on its caller's `Async`: it suspends the caller until
  * the element is taken (backpressure), and fails if downstream is gone or failed.
  *
  * A stage emits to its sink serially: no two `emit`s on one sink are under way at once.
  *
  * An element comes with the `Scope` of what was acquired for it (`Stream.resource`), which lasts until its `emit`
  * returns. A stage that keeps an element for longer, to work on it in a future of its own, leases the scope until
  * it is done, so what the element needs is released only then, and nobody downstream sees any of it.
  */
trait Sink[-A]:
  def emit(x: A)(using Async, Scope): Unit

object Sink:
  def apply[A](f: A => (Async, Scope) ?=> Unit): Sink[A] = new Sink[A]:
    def emit(x: A)(using Async, Scope): Unit = f(x)

/** What has been acquired for the elements a stream is emitting, and is released when its owner and every stage that
  * leased it are done with it. It is the streams' own bookkeeping: a program only ever passes it along, implicitly.
  */
final class Scope private[streams] (parent: Scope | Null, release: (() => Async ?=> Unit) | Null):
  private val holders = AtomicInteger(1) // the owner, and each lease

  private def drop()(using Async): Unit =
    if holders.decrementAndGet() == 0 && release != null then release()

  /** Keeps this scope, and those it is within, from being released until `unlease`. Only taken during an `emit`, while
    * the owner still holds the scope.
    */
  private[streams] def lease(): Unit =
    holders.incrementAndGet()
    if parent != null then parent.lease()

  /** Ends a lease: what no one holds any longer is released, here, the innermost first. */
  private[streams] def unlease()(using Async): Unit =
    try drop()
    finally if parent != null then parent.unlease()

  /** The owner is done: released now, unless leased. */
  private[streams] def close()(using Async): Unit = drop()

object Scope:
  /** The scope of a whole run, which holds nothing. */
  private[streams] def root: Scope = Scope(null, null)

/** A stage between streams: what `Stream.through` takes. */
type Pipe[-A, +B] = Stream[A] => Stream[B]

sealed trait Stream[+A]:

  /** Runs the stream into `downstream` on the caller's `Async`, to its end. A run keeps what it holds to itself: what
    * a stage acquires, it acquires in its `run` and releases before that returns or throws, so a stream holds no state
    * between runs and may be run more than once, and by several runners at once.
    */
  protected def run(downstream: Sink[A])(using Async, Scope): Unit

  /** Applies `f` to up to `parallelism` elements at once, each in its own future, and emits the results one at a time,
    * in the order in which they complete. Upstream waits while `parallelism` elements are under way. What was acquired
    * for an element is kept until `f` is done with it and its result has been taken.
    *
    * The first failure, of `f` or of downstream, fails the stream at once: upstream and what is still under way are
    * cancelled, and the failure is thrown to the stream's runner.
    */
  def parEvalMap(parallelism: Int)[B](f: A => Async ?=> B): Stream[B] =
    parRun(parallelism)((x, out) => out.emit(f(x)))

  /** Works on up to `parallelism` elements at once, each in its own future, with `out` to emit to: what the futures
    * emit goes downstream one element at a time. An element's scope is leased for as long as its work lasts.
    */
  private[streams] def parRun[B](parallelism: Int)(work: (A, Sink[B]) => (Async, Scope) ?=> Unit): Stream[B] =
    new Stream[B] {
      protected def run(downstream: Sink[B])(using Async, Scope): Unit = Async.group { spawn ?=>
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
          def emit(y: B)(using Async, Scope): Unit =
            val turn = emitting.acquire()
            try
              check() // it may have failed while this waited for its turn
              downstream.emit(y)
            catch
              case e: Throwable =>
                fail(e) // recorded before the turn is given up, so that whoever has it next sees it
                throw e
            finally turn.release()
        }

        // Upstream runs in a future of its own, so that a failure can cancel it wherever it waits: leaving the group
        // does.
        val upstream = Future {
          Stream.this.run(
            new Sink[A] {
              def emit(x: A)(using async: Async, scope: Scope): Unit =
                check()
                val permit = permits.acquire() // on upstream's own Async: this is the backpressure
                try check() // it may have failed while this waited for the permit
                catch
                  case e: Throwable =>
                    permit.release()
                    throw e
                scope.lease() // the element outlives this `emit`: what it needs is kept until its work is done
                Future { worker ?=>
                  try
                    try
                      check()
                      work(x, out)(using worker, scope)
                    finally scope.unlease()(using worker)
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

  def map[B](f: A => B): Stream[B] = new Stream[B] {
    protected def run(downstream: Sink[B])(using Async, Scope): Unit =
      Stream.this.run(Sink(x => downstream.emit(f(x))))
  }

  /** Runs the stream `f` makes of each element into downstream, one at a time, on upstream's `Async`: the inner stream
    * is run to its end, and what it acquired released, before upstream's `emit` returns, and its failure is upstream's.
    */
  def flatMap[B](f: A => Stream[B]): Stream[B] = new Stream[B] {
    protected def run(downstream: Sink[B])(using Async, Scope): Unit =
      Stream.this.run(Sink(x => f(x).run(downstream)))
  }

  /** This stream as `pipe` makes of it: `s.through(p)` is `p(s)`, written in the order the elements take. */
  def through[B](pipe: Stream[A] => Stream[B]): Stream[B] = pipe(this)

  /** The first `n` elements. Once downstream has taken the last of them upstream is stopped, where it is: it emits no
    * more, and what it acquired is released.
    */
  def take(n: Long): Stream[A] = new Stream[A] {
    protected def run(downstream: Sink[A])(using Async, Scope): Unit =
      if n > 0 then
        val stop = new Stream.Stop
        var taken = 0L
        try
          Stream.this.run(Sink { x =>
            downstream.emit(x)
            taken += 1
            if taken >= n then throw stop
          })
        catch case s: Stream.Stop if s eq stop => ()
  }

  /** Performs `f` on each element, on upstream's `Async`, and emits nothing: a stream run for what it does. */
  def foreach(f: A => Async ?=> Unit): Stream[Nothing] = new Stream[Nothing] {
    protected def run(downstream: Sink[Nothing])(using Async, Scope): Unit =
      Stream.this.run(Sink(x => f(x)))
  }

  /** A stage written in direct style: `body` reads this stream's elements when it wants them, from `in`, and emits
    * what it makes of them to `out`, as a loop would, keeping what it needs between them in its own variables: what a
    * decoder needs, whose input does not arrive cut where its output is. The stream ends when `body` returns, and
    * upstream, if it has not ended, is stopped there; it fails as `body` does, and `in.read()` throws upstream's
    * failure.
    *
    * A stream that is itself read from somewhere when an element is wanted (`Stream.untilNull`, `Stream.fromChannel`)
    * is read by `body` directly, on its own `Async`, and nothing is read that `body` did not ask for. Any other runs
    * in a future of its own and hands its elements over one at a time, so the stage costs a handover an element; what
    * was acquired for an element is kept until `body` reads the next.
    */
  def transform[B](body: (Stream.Reader[A], Sink[B]) => (Async, Scope) ?=> Unit): Stream[B] = new Stream[B] {
    protected def run(downstream: Sink[B])(using Async, Scope): Unit =
      val direct = Stream.this.reader
      if direct != null then body(direct, downstream)
      else
        Async.group {
          val (elements, running) = Stream.this.pull
          body(Stream.HandedOver(elements, running), downstream)
        }
  }

  /** A reader of this stream's elements where they come from, for one run of it, if it has such a thing: a stream
    * whose elements are read when they are wanted, rather than made by something that runs.
    */
  private[streams] def reader: Stream.Reader[A] | Null = null

  /** This stream, and if it fails, the stream `handler` makes of the failure after it. Only this stream's own failures
    * are handled: one thrown by downstream as it takes an element is downstream's, and neither a cancellation nor a
    * fatal error is handled.
    */
  def handleErrorWith[B >: A](handler: Throwable => Stream[B]): Stream[B] = new Stream[B] {
    protected def run(downstream: Sink[B])(using Async, Scope): Unit =
      val downstreamFailed = AtomicBoolean(false)
      val guarded = new Sink[A] {
        def emit(x: A)(using Async, Scope): Unit =
          try downstream.emit(x)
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

  def runDrain(using Async): Unit =
    run(Sink(_ => ()))(using summon[Async], Scope.root)

  /** Runs the stream in a future, into a channel that is closed when the stream ends or fails.
    *
    * What was acquired for an element is kept while the reader has the element: until it reads again, whether that
    * read takes the next element or finds the channel closed, or until the future is cancelled, as it is when the
    * `Async.Spawn` it was started in ends.
    */
  def runToChannel(using Async.Spawn): ReadableChannel[A] = pull._1

  /** `runToChannel`'s channel, and the future that runs the stream into it, which ends as the stream does. */
  private def pull(using Async.Spawn): (ReadableChannel[A], Future[Unit]) =
    // The end of the stream is handed over as an element is, so that it is known when the reader has come back for
    // more, and so is done with the last element.
    val handover = SyncChannel[A | Stream.End.type]()
    val running = Future {
      var held: Scope | Null = null // the scope of the element the reader has
      def letGo()(using Async): Unit =
        val h = held
        held = null
        if h != null then h.unlease()
      try
        try
          run(
            new Sink[A] {
              def emit(x: A)(using async: Async, scope: Scope): Unit =
                scope.lease()
                try handover.send(x) // taken when the reader reads again: it is done with the element before
                catch
                  case e: Throwable =>
                    scope.unlease()
                    throw e
                letGo()
                held = scope
            }
          )(using summon[Async], Scope.root)
        finally handover.send(Stream.End)
      finally
        try letGo()
        finally handover.close()
    }
    val elements = new ReadableChannel[A] {
      val readSource: Async.Source[Either[Closed, A]] = handover.readSource.transformValuesWith {
        case Right(Stream.End) => Left(Closed)
        case Right(x)          => Right(x.asInstanceOf[A])
        case Left(closed)      => Left(closed)
      }
    }
    (elements, running)

  def runToList(using Async): List[A] =
    val buf = List.newBuilder[A]
    run(Sink(x => buf += x))(using summon[Async], Scope.root)
    buf.result()

object Stream:

  /** Thrown through upstream by the stage that has taken all it wants (`take`), and caught by that stage alone. It is
    * an ordinary exception, since it crosses futures (`parEvalMap`'s), and a future completes with nothing else; so
    * a handler of failures (`handleErrorWith`) leaves it alone by name.
    */
  private[streams] final class Stop extends RuntimeException(null, null, false, false)

  /** A stream's elements for a stage that reads them when it wants them (`transform`). */
  sealed abstract class Reader[+A]:

    /** The next element, or `End` once the stream has ended. Throws the stream's failure if it failed. */
    private[streams] def next()(using Async): A | End.type

    /** The next element, or `None` once the stream has ended. Throws the stream's failure if it failed. */
    final def read()(using Async): Option[A] = next() match
      case End => None
      case x   => Some(x.asInstanceOf[A])

    /** `read`, with `null` for the end and nothing allocated: for a stream none of whose elements is `null`. */
    final def readOrNull()(using Async): A | Null = next() match
      case End => null
      case x   => x.asInstanceOf[A]

    /** Performs `f` on each element that is left. */
    final def foreach(f: A => Unit)(using Async): Unit =
      var x = next()
      while x != End do
        f(x.asInstanceOf[A])
        x = next()

  /** The reader of a stream that runs in a future of its own (`pull`). */
  private final class HandedOver[+A](elements: ReadableChannel[A], running: Future[Unit]) extends Reader[A]:
    private[streams] def next()(using Async): A | End.type = elements.read() match
      case Right(x) => x
      case Left(_) =>
        running.await // the stream's failure, if that is how it ended
        End

  /** The reader of a stream that is read where its elements come from. */
  private final class Direct[+A](read: Async ?=> A | End.type) extends Reader[A]:
    private var ended = false
    private[streams] def next()(using Async): A | End.type =
      if ended then End
      else
        val x = read
        if x == End then ended = true
        x

  /** A stream of what `read` gives each time an element is wanted, as its run emits it. */
  private def reading[A](read: Async ?=> A | End.type): Stream[A] = new Stream[A] {
    protected def run(downstream: Sink[A])(using Async, Scope): Unit =
      var x = read
      while x != End do
        downstream.emit(x.asInstanceOf[A])
        x = read
    private[streams] override def reader: Reader[A] = Direct(read)
  }

  /** The stream of what `next` gives, each time it is asked, until it gives `null`: of what is read from somewhere,
    * a connection or a file, a read at a time. `next` is asked when downstream is done with the element before, and
    * a stage that reads (`transform`) asks it directly.
    */
  def untilNull[A](next: Async ?=> A | Null): Stream[A] = reading:
    val x = next
    if x == null then End else x.asInstanceOf[A]

  /** The stream of no elements. */
  val empty: Stream[Nothing] = new Stream[Nothing] {
    protected def run(downstream: Sink[Nothing])(using Async, Scope): Unit = ()
  }

  /** The stream of these elements. */
  def apply[A](xs: A*): Stream[A] = new Stream[A] {
    protected def run(downstream: Sink[A])(using Async, Scope): Unit = xs.foreach(downstream.emit)
  }

  /** The end of a stream, handed to a channel's reader as an element is (`runToChannel`). */
  private[streams] object End

  /** A stream of the resource's one value: each run acquires the resource, and releases it once what is downstream is
    * done with the value: when its `emit` has returned, or failed, and every stage that kept the value for longer
    * (`parEvalMap`, `parJoin`) has finished with it.
    */
  def resource[A](r: Resource[A]): Stream[A] = new Stream[A] {
    protected def run(downstream: Sink[A])(using async: Async, parent: Scope): Unit =
      val handle = r.acquire()
      val scope = Scope(parent, () => handle.release())
      try downstream.emit(handle.value)(using async, scope)
      finally scope.close()
  }

  extension [A](streams: Stream[Stream[A]])
    /** Runs up to `parallelism` of the streams at once, each in its own future, and emits their elements one at a time,
      * as they come. What was acquired for a stream is kept until it has ended. Fails as `parEvalMap` does.
      */
    def parJoin(parallelism: Int): Stream[A] =
      streams.parRun(parallelism)((inner, out) => inner.run(out))

  def withEmitter[A](emitter: Sink[A] => (Async, Scope) ?=> Unit): Stream[A] = new Stream[A] {
    protected def run(downstream: Sink[A])(using Async, Scope): Unit =
      emitter(downstream)
  }

  /** The stream of what is read from `ch`, until it is closed. */
  def fromChannel[A](ch: Channel[A]): Stream[A] = reading:
    ch.read() match
      case Right(value) => value
      case Left(_)      => End
