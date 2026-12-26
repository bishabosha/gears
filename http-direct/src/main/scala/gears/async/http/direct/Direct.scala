package gears.async.http.direct

import gears.async.Async
import gears.async.io.Io
import gears.async.streams.Chunk
import gears.async.streams.Stream

import java.util.concurrent.CancellationException

import sttp.capabilities.Streams
import sttp.monad.MonadError

/** The effect that sttp's client and tapir's server are given here: a result that takes gears' capability to suspend
  * where it is asked for. Code of this effect is direct: it runs where it is called, and suspends as gears code does.
  */
type Direct[X] = Async ?=> X

/** `Direct` as the libraries ask to be told of an effect: one thing after another, and failures thrown. What is said to
  * block (`blocking`) is run where it is asked for, as the rest is, by this: `DirectMonad.onBackend` is the one that
  * runs it as the backend runs what blocks, and is the one to give a library that says so of anything.
  */
object DirectMonad extends DirectMonad:

  /** `Direct`, with what blocks run as a blocking op of the backend's, where it has them: off the threads that run the
    * program's futures, and interrupted if it is no longer waited for.
    */
  def onBackend(using io: Io[BlockingOps]): MonadError[Direct] = new DirectMonad:
    override def blocking[T](t: => T): Direct[T] = Blocking(t)

open class DirectMonad extends MonadError[Direct]:
  def unit[T](t: T): Direct[T] = t
  def map[T, T2](fa: Direct[T])(f: T => T2): Direct[T2] = f(fa)
  def flatMap[T, T2](fa: Direct[T])(f: T => Direct[T2]): Direct[T2] = f(fa)
  def error[T](t: Throwable): Direct[T] = throw t
  protected def handleWrappedError[T](rt: Direct[T])(h: PartialFunction[Throwable, Direct[T]]): Direct[T] =
    try rt
    catch
      // Not what was cancelled: that is no failure of its own to be made something of, and is left to unwind.
      case e: Throwable if !e.isInstanceOf[CancellationException] && h.isDefinedAt(e) => h(e)
  def ensure[T](f: Direct[T], e: => Direct[Unit]): Direct[T] = ensure2(f, e)
  // Said outright, and not left to be `ensure`: what `f` is, is found out within the `try`, so that `e` is run also
  // where finding it out fails, which is what this one is for.
  override def ensure2[T](f: => Direct[T], e: => Direct[Unit]): Direct[T] =
    try f
    finally e

/** Gears' streams, as the libraries are told of them: a body that is streamed is a stream of chunks of bytes. */
trait GearsStreams extends Streams[GearsStreams]:
  override type BinaryStream = Stream[Chunk[Byte]]
  override type Pipe[A, B] = gears.async.streams.Stream[A] => gears.async.streams.Stream[B]

object GearsStreams extends GearsStreams
