package gears.async.http.direct

import gears.async.Async
import gears.async.streams.Chunk
import gears.async.streams.Stream

import java.util.concurrent.CancellationException

import sttp.capabilities.Streams
import sttp.monad.MonadError

/** The effect that sttp's client and tapir's server are given here: a result that takes gears' capability to suspend
  * where it is asked for. Code of this effect is direct: it runs where it is called, and suspends as gears code does.
  */
type Direct[X] = Async ?=> X

/** `Direct` as the libraries ask to be told of an effect: one thing after another, and failures thrown. */
object DirectMonad extends MonadError[Direct]:
  def unit[T](t: T): Direct[T] = t
  def map[T, T2](fa: Direct[T])(f: T => T2): Direct[T2] = f(fa)
  def flatMap[T, T2](fa: Direct[T])(f: T => Direct[T2]): Direct[T2] = f(fa)
  def error[T](t: Throwable): Direct[T] = throw t
  protected def handleWrappedError[T](rt: Direct[T])(h: PartialFunction[Throwable, Direct[T]]): Direct[T] =
    try rt
    catch
      // Not what was cancelled: that is no failure of its own to be made something of, and is left to unwind.
      case e: Throwable if !e.isInstanceOf[CancellationException] && h.isDefinedAt(e) => h(e)
  // What blocks is run on a thread of its own where there are threads, and interrupted if it is no longer waited for.
  override def blocking[T](t: => T): Direct[T] = Blocking(t)
  def ensure[T](f: Direct[T], e: => Direct[Unit]): Direct[T] =
    try f
    finally e

/** Gears' streams, as the libraries are told of them: a body that is streamed is a stream of chunks of bytes. */
trait GearsStreams extends Streams[GearsStreams]:
  override type BinaryStream = Stream[Chunk[Byte]]
  override type Pipe[A, B] = gears.async.streams.Stream[A] => gears.async.streams.Stream[B]

object GearsStreams extends GearsStreams
