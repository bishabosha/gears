package gears.async.io.testkit

import gears.async.Async
import gears.async.io.Blocking
import gears.async.io.Io
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp.Signal

import java.io.IOException
import java.util.concurrent.atomic.AtomicBoolean
import scala.scalanative.posix
import scala.scalanative.posix.poll.*
import scala.scalanative.posix.pollOps.*
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

/** The signals sent to the program, for `StreamApp.IoSupport`, as this platform has them. */
object ProcessSignals:
  private val listening = AtomicBoolean(false)

  // The pipe a signal is written to as it arrives, by its number, and read from by whoever listens: what the system
  // runs when a signal arrives may do very little, and writing a byte is of that little.
  @volatile private var writeEnd = -1
  private var readEnd = -1

  private val arrived: CFuncPtr1[CInt, Unit] = CFuncPtr1.fromScalaFunction { (number: CInt) =>
    val end = writeEnd
    if end >= 0 then
      val byte = stackalloc[Byte]()
      !byte = number.toByte
      posix.unistd.write(end, byte, 1.toCSize): Unit
  }

  private def number(signal: Signal): CInt = signal match
    case Signal.Interrupt => posix.signal.SIGINT
    case Signal.Terminate => posix.signal.SIGTERM
    case Signal.Hangup    => posix.signal.SIGHUP

  /** Those of `of` that arrive while the scope is open, which then do what they did before. Each is waited for by a
    * blocking op of the backend's, a little at a time, looking between for the op having been cancelled.
    */
  def listen(of: Seq[Signal])(using io: Io[Blocking])(using Scope, Async): Stream[Signal] =
    if !listening.compareAndSet(false, true) then
      throw new IllegalStateException("The program's signals are being listened for already")
    val wanted = of.distinct
    Scope.bracket {
      try
        if readEnd < 0 then
          val ends = stackalloc[CInt](2)
          if posix.unistd.pipe(ends) != 0 then throw new IOException("No pipe for the program's signals")
          readEnd = ends(0)
          writeEnd = ends(1)
        wanted.map(signal => signal -> posix.signal.signal(number(signal), arrived))
      catch
        case e: Throwable =>
          listening.set(false)
          throw e
    } { before =>
      before.foreach((signal, handler) => posix.signal.signal(number(signal), handler))
      listening.set(false)
    }
    val read = readEnd
    val taken = new Array[Int](1)
    Stream
      .eval {
        io.perform(io.ops.blocking { () =>
          val waiting = stackalloc[struct_pollfd]()
          waiting.fd = read
          waiting.events = POLLIN.toShort
          // A wait that a signal cuts short is one to begin again: the signal is in the pipe by then.
          while poll(waiting, 1.toUSize, 100) <= 0 do
            if Thread.interrupted() then throw new InterruptedException("The wait for a signal was cancelled")
          val byte = stackalloc[Byte]()
          taken(0) = if posix.unistd.read(read, byte, 1.toCSize) == 1 then !byte & 0xff else -1
        })
        wanted.find(number(_) == taken(0))
      }
      .repeat
      .filter(_.isDefined)
      .map(_.get)
