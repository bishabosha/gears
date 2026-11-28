package gears.async.streams

import gears.async.Async
import gears.async.Future
import gears.async.Channel
import gears.async.ReadableChannel
import gears.async.SyncChannel
import gears.async.Semaphore

import java.util.concurrent.atomic.AtomicReference
import scala.util.Failure
import scala.util.Success

/** Where a stream's stage puts its elements. `emit` is performed on its caller's `Async`: it suspends the caller until
  * the element is taken (backpressure), and fails if downstream is gone or failed.
  *
  * A stage emits to its sink serially: no two `emit`s on one sink are under way at once.
  */
trait Sink[-A]:
  def emit(x: A)(using Async): Unit

object Sink:
  def apply[A](f: A => Async ?=> Unit): Sink[A] = new Sink[A]:
    def emit(x: A)(using Async): Unit = f(x)

sealed trait Stream[+A]:

  /** Runs the stream into `downstream` on the caller's `Async`, to its end. A run keeps what it holds to itself: what
    * a stage acquires, it acquires in its `run` and releases before that returns or throws, so a stream holds no state
    * between runs and may be run more than once, and by several runners at once.
    */
  protected def run(downstream: Sink[A])(using Async): Unit

  /** Applies `f` to up to `parallelism` elements at once, each in its own future, and emits the results one at a time,
    * in the order in which they complete. Upstream waits while `parallelism` elements are under way.
    *
    * The first failure, of `f` or of downstream, fails the stream at once: upstream and what is still under way are
    * cancelled, and the failure is thrown to the stream's runner.
    */
  def parEvalMap(parallelism: Int)[B](f: A => Async ?=> B): Stream[B] = new Stream[B] {
    protected def run(downstream: Sink[B])(using Async): Unit = Async.group { spawn ?=>
      val permits = Semaphore(parallelism)
      val emitting = Semaphore(1) // one result into downstream at a time, in completion order
      val failure = AtomicReference[Throwable | Null](null)
      val failed = Future.Promise[Unit]() // completed by the first failure, so that the runner need not wait for upstream

      def fail(e: Throwable): Unit =
        if failure.compareAndSet(null, e) then failed.complete(Failure(e))

      // Upstream runs in a future of its own, so that a failure can cancel it wherever it waits: leaving the group does.
      val upstream = Future {
        Stream.this.run(
          new Sink[A] {
            def emit(x: A)(using Async): Unit =
              val permit = permits.acquire() // on upstream's own Async: this is the backpressure
              Future {
                try
                  val result = f(x)
                  val turn = emitting.acquire()
                  try downstream.emit(result)
                  finally turn.release()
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
        case Success(_) =>
          val first = failure.get()
          if first != null then throw first
    }
  }

  def map[B](f: A => B): Stream[B] = new Stream[B] {
    protected def run(downstream: Sink[B])(using Async): Unit =
      Stream.this.run(Sink(x => downstream.emit(f(x))))
  }

  /** Runs the stream `f` makes of each element into downstream, one at a time, on upstream's `Async`: the inner stream
    * is run to its end, and what it acquired released, before upstream's `emit` returns, and its failure is upstream's.
    */
  def flatMap[B](f: A => Stream[B]): Stream[B] = new Stream[B] {
    protected def run(downstream: Sink[B])(using Async): Unit =
      Stream.this.run(Sink(x => f(x).run(downstream)))
  }

  def runDrain(using Async): Unit =
    run(Sink(_ => ()))

  /** Runs the stream in a future, into a channel that is closed when the stream ends or fails. */
  def runToChannel(using Async.Spawn): ReadableChannel[A] =
    val downstream = SyncChannel[A]()
    Future {
      try run(Sink(x => downstream.send(x)))
      finally downstream.close()
    }
    downstream

  def runToList(using Async): List[A] =
    val buf = List.newBuilder[A]
    run(Sink(x => buf += x))
    buf.result()

object Stream:

  /** A stream of the resource's one value: each run acquires the resource, and releases it once what is downstream has
    * taken the value and returned, or failed.
    */
  def resource[A](r: Resource[A]): Stream[A] = new Stream[A] {
    protected def run(downstream: Sink[A])(using Async): Unit =
      r.use(downstream.emit(_))
  }

  def withEmitter[A](emitter: Sink[A] => Async ?=> Unit): Stream[A] = new Stream[A] {
    protected def run(downstream: Sink[A])(using Async): Unit =
      emitter(downstream)
  }

  def fromChannel[A](ch: Channel[A]): Stream[A] = new Stream[A] {
    protected def run(downstream: Sink[A])(using Async): Unit =
      var continue = true
      while continue do
        ch.read() match
          case Left(_) =>
            continue = false
          case Right(value) =>
            downstream.emit(value)
  }
