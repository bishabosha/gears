package gears.async.streams

import gears.async.Async
import gears.async.Future
import gears.async.Channel
import gears.async.ReadableChannel
import gears.async.SyncChannel
import gears.async.Semaphore

import java.util.concurrent.atomic.AtomicReference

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
  protected def acquire()(using Async): Unit = ()
  protected def run(downstream: Sink[A])(using Async): Unit
  protected def close()(using Async): Unit = ()

  /** Acquires this stream, runs it into `downstream` on the caller's `Async`, and closes it however the run ended. */
  private def runInto(downstream: Sink[A])(using Async): Unit =
    acquire()
    try run(downstream)
    finally close()

  /** Applies `f` to up to `parallelism` elements at once, each in its own future, and emits the results one at a time,
    * in the order in which they complete. Upstream waits while `parallelism` elements are under way.
    *
    * The first failure, of `f` or of downstream, fails the stream: it is rethrown to upstream at its next element, or
    * when upstream ends, and what is still under way is cancelled.
    */
  def parEvalMap(parallelism: Int)[B](f: A => Async ?=> B): Stream[B] = new Stream[B] {
    override protected def acquire()(using Async): Unit =
      Stream.this.acquire()
    override protected def close()(using Async): Unit =
      Stream.this.close()

    protected def run(downstream: Sink[B])(using Async): Unit = Async.group { spawn ?=>
      val permits = Semaphore(parallelism)
      val emitting = Semaphore(1) // one result into downstream at a time, in completion order
      val failure = AtomicReference[Throwable | Null](null)

      def check(): Unit =
        val e = failure.get()
        if e != null then throw e

      Stream.this.run(
        new Sink[A] {
          def emit(x: A)(using Async): Unit =
            check()
            val permit = permits.acquire() // on upstream's own Async: this is the backpressure
            try check()
            catch
              case e: Throwable =>
                permit.release()
                throw e
            Future {
              try
                val result = f(x)
                val turn = emitting.acquire()
                try downstream.emit(result)
                finally turn.release()
              catch case e: Throwable => failure.compareAndSet(null, e)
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
      check()
    }
  }

  def map[B](f: A => B): Stream[B] = new Stream[B] {
    override protected def acquire()(using Async): Unit =
      Stream.this.acquire()
    override protected def close()(using Async): Unit =
      Stream.this.close()

    protected def run(downstream: Sink[B])(using Async): Unit =
      Stream.this.run(Sink(x => downstream.emit(f(x))))
  }

  /** Runs the stream `f` makes of each element into downstream, one at a time, on upstream's `Async`: the inner stream
    * is acquired, run to its end and closed before upstream's `emit` returns, and its failure is upstream's.
    */
  def flatMap[B](f: A => Stream[B]): Stream[B] = new Stream[B] {
    override protected def acquire()(using Async): Unit =
      Stream.this.acquire()
    override protected def close()(using Async): Unit =
      Stream.this.close()

    protected def run(downstream: Sink[B])(using Async): Unit =
      Stream.this.run(Sink(x => f(x).runInto(downstream)))
  }

  def runDrain(using Async): Unit =
    runInto(Sink(_ => ()))

  /** Runs the stream in a future, into a channel that is closed when the stream ends or fails. */
  def runToChannel(using Async.Spawn): ReadableChannel[A] =
    val downstream = SyncChannel[A]()
    Future {
      try runInto(Sink(x => downstream.send(x)))
      finally downstream.close()
    }
    downstream

  def runToList(using Async): List[A] =
    val buf = List.newBuilder[A]
    runInto(Sink(x => buf += x))
    buf.result()

object Stream:

  /** A stream of the resource's one value, which is released when the stream is closed: when what is downstream of it
    * has taken the value and returned.
    */
  def resource[A](r: Resource[A]): Stream[A] = new Stream[A] {
    var handle: r.Handle[A] | Null = null
    override protected def acquire()(using Async): Unit =
      handle = r.acquire()

    protected def run(downstream: Sink[A])(using Async): Unit =
      val h = handle
      if h != null then downstream.emit(h.value)

    override protected def close()(using Async): Unit =
      val h = handle
      handle = null
      if h != null then h.release()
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
