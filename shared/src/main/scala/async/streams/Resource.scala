package gears.async.streams

import gears.async.Async

import language.experimental.captureChecking
import caps.unsafe.unsafeAssumePure

/** What a [[Resource]] is made with: had only within `Resource.open`, which has what is made with it released, and good for
  * one. Under capture checking it does not leave there, and neither does what is made with it but as the result.
  */
final class Opening private[streams] () extends caps.ExclusiveCapability:
  private var made: AnyRef | Null = null
  private var over = false

  private[streams] def makes(resource: AnyRef^): Unit = synchronized {
    if over then throw IllegalStateException("Made outside of Resource.open, or by one that is over")
    if made != null then throw IllegalStateException("Resource.open opens one resource: each is opened by its own")
    made = unsafeAssumePure(resource) // unchecked: only compared
  }

  /** Makes nothing more. Whether `resource` is what was made. */
  private[streams] def ends(resource: AnyRef | Null): Boolean = synchronized {
    over = true
    resource != null && (made eq resource)
  }

/** A resource that lives as long as the scope it is opened in: for a value with state that is to be released.
  * {{{
  * class Session(using Opening^) extends Resource:
  *   def send(text: String): Unit = ...
  *   def release()(using Ending^, Async^): Unit = ... // called when the scope ends
  *
  * def session()(using s: Scope^, a: Async^): Session^{s} = Resource.open(new Session)
  * }}}
  * It is made in `Resource.open` and nowhere else, as that takes an [[Opening]], so there is none that is not released.
  * It is not released before the scope ends, as that takes an `Ending`. Both hold whether captures are checked or
  * not. Where they are, it does not escape the scope either.
  */
abstract class Resource(using private val opening: Opening^):
  opening.makes(this)

  /** What a scope calls `release` with, and no one else can: only a scope makes one, for this resource alone, once its
    * turn has come. So it releases nothing early, and nothing else. Under capture checking it is lent for as long as
    * that takes. A `release` that still gets it out, as an `Any` to be cast back or in a future of a group that
    * outlives the call, could be called again with it: that is for whoever writes the `release` not to do, and nothing
    * checks it as the program runs.
    */
  final class Ending private[streams] () extends caps.ExclusiveCapability

  /** Releases it. Called once, when the scope ends, after what was opened later has been released. */
  def release()(using Ending^, Async^): Unit

object Resource:

  /** Opens what `make` makes, which is released when `s` ends. What fails as it is made is not released, as there may
    * be only half of it. So what can fail once it is made is to come after it is opened, and then it is released at
    * once:
    * {{{
    * Scope.extend:
    *   val session = Resource.open(new Session)
    *   session.greet()
    *   session
    * }}}
    */
  def open[A <: Resource](using s: Scope^)(make: s.Opens[A])(using a: Async^): A^{s} =
    s.resource[A, {}](make)

  /** As `open`, of a resource made of `from` too, which nothing says lasts as long as `s`: the result is still said to
    * be made of `from`, so it goes no further than `from` does. But it is released when `s` ends, which may be after
    * `from` has: use this only where its `release` can do without `from`, or bears its having ended.
    */
  def borrowing[A <: Resource](using s: Scope^)(from: AnyRef^)(make: s.OpensOf[A, {from}])(using a: Async^): A^{s, from} =
    s.resource[A, {from}](make)

  /** As `borrowing`, of a resource made of `one` and of `other`: its `release` is to bear either's having ended. */
  def borrowingBoth[A <: Resource](using s: Scope^)(one: AnyRef^, other: AnyRef^)(make: s.OpensOf[A, {one, other}])(using
      a: Async^
  ): A^{s, one, other} =
    s.resource[A, {one, other}](make)
