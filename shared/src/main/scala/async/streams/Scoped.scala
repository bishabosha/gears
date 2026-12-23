package gears.async.streams

import gears.async.Async

import language.experimental.captureChecking

/** What a scope calls the `release` of `A` with, and no one else can: only a scope makes one, for the one resource it
  * is releasing, once its turn has come. So it releases nothing early, and nothing else. Under capture checking it is
  * lent for as long as that takes, and not kept beyond the call but as an `Any`, which is of no use without a cast.
  */
final class Ending[A] private[streams] () extends caps.ExclusiveCapability

/** A resource that lives as long as the scope it is made in: for a value with state that is to be released.
  * {{{
  * class Session(using Scope^) extends Scoped:
  *   def send(text: String): Unit = ...
  *   def release()(using Ending[this.type]^, Async^): Unit = ... // called when the scope ends
  *
  * def session()(using s: Scope^, a: Async^): Session^{s} = Scoped.open(new Session)
  * }}}
  * It cannot be made without a scope, so under capture checking it is an `A^{s}` from the start, and does not escape
  * the scope. And it is not released before the scope ends, checked or not: that takes an [[Ending]] of its own.
  */
abstract class Scoped(using val scope: Scope^):

  /** Releases it. Called once, when the scope ends, after what was opened later has been released. */
  def release()(using Ending[this.type]^, Async^): Unit

object Scoped:

  /** Has `made` released when `s` ends. One that is made and not opened is never released. */
  def open[A <: Scoped](using s: Scope^)(made: s.Made[A])(using a: Async^): A^{s} =
    s.scoped[A](made)
