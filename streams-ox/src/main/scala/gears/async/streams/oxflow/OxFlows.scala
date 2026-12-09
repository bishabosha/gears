package gears.async.streams.oxflow

import gears.async.Async
import gears.async.ChannelClosedException
import gears.async.Future
import gears.async.SyncChannel
import gears.async.streams.Stream
import gears.async.uninterruptible

import java.util.concurrent.CancellationException
import scala.util.Success

import ox.flow.Flow

/** Gears' streams and Ox's flows, each as the other.
  *
  * Each runs where its own library runs it: a stream in a future of gears', a flow on a thread of its own, as Ox's
  * flows are run on threads. What one emits is handed to the other an element at a time, and the one that emits waits
  * until the other has taken it, so neither runs ahead of the other. Nothing of gears' suspends beneath a frame of
  * Ox's, and no stage of Ox's is entered from a thread other than the one that runs its flow, which each library asks
  * of its own.
  *
  * The one that is converted ends as the other does: when the other has taken all it wants, fails, or is cancelled or
  * interrupted, it is stopped, and what it held is released before the other goes on.
  */
private object Handoff:
  /** What is handed over besides the elements: the end, or the failure that ended it. */
  case object End
  final case class Failed(cause: Throwable)

  /** Hands on what is read from `channel`, to its end, and throws what it failed with. */
  inline def drain[A](channel: SyncChannel[A | End.type | Failed])(inline take: A => Unit)(using Async): Unit =
    var more = true
    while more do
      channel.read() match
        case Left(_)              => more = false
        case Right(End)           => more = false
        case Right(Failed(cause)) => throw cause
        case Right(element)       => take(element.asInstanceOf[A])

extension [A](stream: Stream[A])

  /** This stream as a flow of Ox's. Each run of the flow runs the stream, in a future of its own, for as long as the
    * flow is run.
    */
  def toFlow(using Async.FromSync.Blocking): Flow[A] =
    import Handoff.*
    Flow.usingEmit: emit =>
      // On the thread that runs the flow, which is where its elements are to be emitted. The stream's future is
      // this block's: cancelled, and waited for, however the block is left.
      Async.blocking:
        val channel = SyncChannel[A | End.type | Failed]()
        Future:
          val end =
            try
              stream.evalSink(channel.send(_)).foreachDrop
              End
            catch
              case e: (CancellationException | ChannelClosedException) => throw e
              case e: Throwable                                        => Failed(e)
          channel.send(end)
        drain(channel)(emit(_))

extension [A](flow: Flow[A])

  /** This flow as a stream of gears'. Each run of the stream runs the flow, on a thread of its own, for as long as the
    * stream is run.
    */
  def toStream(using Async.FromSync.Blocking): Stream[A] =
    import Handoff.*
    Stream.withEmitter: emit =>
      val channel = SyncChannel[A | End.type | Failed]()
      val ended = Future.Promise[Unit]()
      val thread = Thread
        .ofVirtual()
        .unstarted: () =>
          try
            Async.blocking:
              val end =
                try
                  flow.runForeach(channel.send(_))
                  End
                catch
                  case e: Throwable => Failed(e)
              // To a stream that is still there: one that has stopped wants neither.
              try channel.send(end)
              catch case e: ChannelClosedException => ()
          catch case e: InterruptedException => ()
          finally ended.complete(Success(()))
      thread.start()
      try drain(channel)(emit(_))
      finally
        // The flow is stopped where it is, if it is still running, and is gone before the stream is.
        channel.close()
        thread.interrupt()
        uninterruptible(ended.await)
