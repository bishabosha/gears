package gears.async.io.testkit

import gears.async.Async
import gears.async.UnboundedChannel
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp.Signal

import java.util.concurrent.atomic.AtomicBoolean

/** The signals sent to the program, for `StreamApp.IoSupport`, as this platform has them. */
object ProcessSignals:
  private val listening = AtomicBoolean(false)

  private def named(signal: Signal): String = signal match
    case Signal.Interrupt => "INT"
    case Signal.Terminate => "TERM"
    case Signal.Hangup    => "HUP"

  /** Those of `of` that arrive while the scope is open, which then do what they did before: the JVM is told of each by
    * a thread of its own, and what it was told waits here until it is taken.
    *
    * A signal that was ignored when the JVM started is never heard, here alone of the platforms: the JVM leaves such a
    * signal as it found it. It is so of an interrupt for a program started in the background by a shell that has no job
    * control, and of a hangup under `nohup`.
    */
  def listen(of: Seq[Signal])(using Scope, Async): Stream[Signal] =
    if !listening.compareAndSet(false, true) then
      throw new IllegalStateException("The program's signals are being listened for already")
    val arrived = UnboundedChannel[Signal]()
    Scope.bracket {
      try
        of.distinct.map { signal =>
          val its = new sun.misc.Signal(named(signal))
          its -> sun.misc.Signal.handle(its, _ => arrived.sendImmediately(signal))
        }
      catch
        case e: Throwable =>
          listening.set(false)
          throw e
    } { before =>
      before.foreach((its, handler) => sun.misc.Signal.handle(its, handler))
      listening.set(false)
    }
    Stream.eval(arrived.read().toOption.get).repeat
