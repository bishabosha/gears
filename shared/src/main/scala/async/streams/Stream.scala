package gears.async.streams

import gears.async.Async
import gears.async.Future
import gears.async.Channel
import gears.async.ReadableChannel
import gears.async.SendableChannel
import gears.async.SyncChannel
import gears.async.Semaphore
import gears.async.Async.Source
import gears.async.Channel.Closed

sealed trait Stream[+A]:
  protected def acquire()(using Async): Unit = ()
  protected def run(downstream: SendableChannel[A])(using Async): Unit
  protected def close()(using Async): Unit = ()

  def parEvalMap(parallelism: Int)[B](f: A => Async ?=> B): Stream[B] = new Stream[B] {
    override protected def acquire()(using Async): Unit =
      Stream.this.acquire()
    override protected def close()(using Async): Unit =
      Stream.this.close()

    protected def run(downstream: SendableChannel[B])(using Async): Unit = Async.group {
      val semaphore = Semaphore(parallelism)
      Stream.this.run(
        new SendableChannel[A] {
          def sendSource(x: A): Source[Either[Closed.type, Unit]] =
            val guard = semaphore.acquire()
            try
              Future {
                val result = f(x)
                downstream.sendSource(result)
              }.await
            finally
              guard.release()

        }
      )
    }
  }

  def map[B](f: A => B): Stream[B] = new Stream[B] {
    override protected def acquire()(using Async): Unit =
      Stream.this.acquire()
    override protected def close()(using Async): Unit =
      Stream.this.close()

    protected def run(downstream: SendableChannel[B])(using Async): Unit =
      Stream.this.run(
        new SendableChannel[A] {
          def sendSource(x: A): Source[Either[Closed.type, Unit]] =
            downstream.sendSource(f(x))
        }
      )
  }

  def flatMap[B](f: A => Stream[B]): Stream[B] = new Stream[B] {
    override protected def acquire()(using Async): Unit =
      Stream.this.acquire()
    override protected def close()(using Async): Unit =
      Stream.this.close()

    protected def run(downstream: SendableChannel[B])(using Async): Unit = Async.group {
      Stream.this.run(
        new SendableChannel[A] {
          def sendSource(x: A): Source[Either[Closed.type, Unit]] =
            println("Running flatMap for element: " + x)
            val done = SyncChannel[Unit]()
            Future {
              val s = f(x)
              println("Running flatMap on new stream: " + s)
              val ch = s.runToChannel
              var cont = true
              while cont do
                ch.read() match
                  case Left(_) =>
                    cont = false
                  case Right(elem) =>
                    downstream.sendSource(elem).awaitResult match
                      case Left(_) =>
                        cont = false
                      case Right(_) =>
                        // continue
              done.send(())
            }
            done.readSource
        }
      )
    }
  }

  def runDrain(using Async): Unit =
    Async.group {
      acquire()
      val downstream = SyncChannel[A]()
      val reader = Future {
        var continue = true
        while continue do
          downstream.read() match
            case Left(_) =>
              continue = false
            case Right(_) =>
              // do nothing

      }
      try
        run(downstream)
        reader.await
      finally
        downstream.close()
    }

  def runToChannel(using Async.Spawn): ReadableChannel[A] =
    val downstream = SyncChannel[A]()
    Future {
      acquire()
      try
        run(downstream)
      finally
        downstream.close()
    }
    downstream

  def runToList(using Async): List[A] = Async.group {
    acquire()
    val downstream = SyncChannel[A]()
    val reader = Future {
      var buf = List.newBuilder[A]
      var continue = true
      while continue do
        downstream.read() match
          case Left(_) =>
            continue = false
          case Right(value) =>
            buf += value
      buf.result()
    }
    try
      run(downstream)
      reader.await
    finally
      downstream.close()
  }

object Stream:

  def resource[A](r: Resource[A]): Stream[A] = new Stream[A] {
    var handle: r.Handle[A] | Null = null
    override protected def acquire()(using Async): Unit =
      handle = r.acquire()

    protected def run(downstream: SendableChannel[A])(using Async): Unit =
      val h = handle
      if h != null then downstream.send(h.value)

    override protected def close()(using Async): Unit =
      val h = handle
      if h != null then h.release()
  }


  def withEmitter[A](emitter: SendableChannel[A] => Async ?=> Unit): Stream[A] = new Stream[A] {
    protected def run(downstream: SendableChannel[A])(using Async): Unit =
      emitter(downstream)
  }

  def fromChannel[A](ch: Channel[A]): Stream[A] = new Stream[A] {
    protected def run(downstream: SendableChannel[A])(using Async): Unit =
      var continue = true
      while continue do
        ch.read() match
          case Left(_) =>
            continue = false
          case Right(value) =>
            downstream.send(value)
  }
