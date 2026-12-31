package gears.async.streams

import gears.async.Async
import gears.async.io.Handles
import gears.async.io.Io
import gears.async.io.Slot

import language.experimental.captureChecking
import language.experimental.separationChecking

/** What the op `open` makes puts in the slot it is given. */
private[streams] def made[H <: AnyRef](using io: Io[Handles])(open: Slot[H] => io.Op)(using Async^): H =
  val slot = Slot[H]()
  io.perform(open(slot))
  slot.clear()

/** A handle, as `made`, which the op `close` makes closes when the scope ends. */
private[streams] def handle[H <: AnyRef](using
    io: Io[Handles]
)(open: Slot[H] -> io.Op, close: H^ -> io.Op)(using s: Scope^, a: Async^): H^{s} =
  Scope.bracket(made(open))(h => io.perform(close(h)))
