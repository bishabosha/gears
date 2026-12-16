package gears.async.io.testkit

import gears.async.Async
import gears.async.UnboundedChannel
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp.Signal

import scala.scalajs.js

/** The signals sent to the program, for `StreamApp.IoSupport`, as this platform has them. */
object ProcessSignals:
  private val process = js.Dynamic.global.process
  private var listening = false

  private def named(signal: Signal): String = signal match
    case Signal.Interrupt => "SIGINT"
    case Signal.Terminate => "SIGTERM"
    case Signal.Hangup    => "SIGHUP"

  /** Those of `of` that arrive while the scope is open, which then do what they did before: Node tells of each, and
    * what it told waits here until it is taken. While it is listened for, a signal does not end the program.
    */
  def listen(of: Seq[Signal])(using Scope, Async): Stream[Signal] =
    if listening then throw new IllegalStateException("The program's signals are being listened for already")
    listening = true
    val arrived = UnboundedChannel[Signal]()
    Scope.bracket {
      of.distinct.map { signal =>
        val told: js.Function0[Unit] = () => arrived.sendImmediately(signal)
        process.on(named(signal), told)
        signal -> told
      }
    } { told =>
      told.foreach((signal, handler) => process.removeListener(named(signal), handler))
      listening = false
    }
    Stream.eval(arrived.read().toOption.get).repeat
