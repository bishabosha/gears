package gears.async.streams

import gears.async.Async

import language.experimental.captureChecking
import language.experimental.separationChecking
import caps.unsafe.{unsafeAssumePure, untrackedCaptures}

/** A resource that lives as long as the scope it is opened in: for a value with state that is to be released.
  * {{{
  * class Session(using Opening^) extends Resource:
  *   def send(text: String): Unit = ...
  *   def release()(using Ending^, Async^): Unit = ... // called when the scope ends
  *
  * def session()(using s: Scope^, a: Async^): Session^{s} = Resource.open(new Session)
  * }}}
  * It is made in `Resource.open` and nowhere else, as that takes an `Opening`, so there is none that is not released.
  * It is not released before the scope ends, as that takes an `Ending`. Both hold whether captures are checked or
  * not. Where they are, it does not escape the scope either.
  */
abstract class Resource(using private val opening: Resource.Opening^):
  opening.makes(this)

  /** What a scope calls `release` with, and no one else can: only `Resource.open` has one made, for this resource
    * alone, once its turn has come. So it releases nothing early, and nothing else. Under capture checking it is lent for as long as
    * that takes. A `release` that still gets it out, as an `Any` to be cast back or in a future of a group that
    * outlives the call, could be called again with it: that is for whoever writes the `release` not to do, and nothing
    * checks it as the program runs.
    */
  final class Ending private[Resource] () extends caps.ExclusiveCapability

  /** Releases it. Called once, when the scope ends, after what was opened later has been released. */
  def release()(using Ending^, Async^): Unit

object Resource:

  /** What a [[Resource]] is made with: had only within `Resource.open`, which has what is made with it released, and
    * good for one. Under capture checking it does not leave there, and neither does what is made with it but as the
    * result.
    */
  final class Opening private[Resource] () extends caps.ExclusiveCapability:
    // What was made with it, and then `Over`, once it makes nothing more.
    @untrackedCaptures private var made: AnyRef | Null = null

    private[Resource] def makes(resource: AnyRef^): Unit = synchronized {
      if made eq Over then throw IllegalStateException("Made outside of Resource.open, or by one that is over")
      if made != null then throw IllegalStateException("Resource.open opens one resource: each is opened by its own")
      made = unsafeAssumePure(resource) // unchecked: only compared
    }

    /** Makes nothing more. What it made, if anything. */
    private[Resource] def end(): AnyRef | Null = synchronized {
      val was = made
      made = Over
      was
    }

  private object Over

  /** Opens what `make` makes, which is released when `s` ends. What fails as it is made is not released, as there may
    * be only half of it. So what can fail once it is made is to come after it is opened, and then it is released at
    * once:
    * {{{
    * Scope.extend:
    *   val session = Resource.open(new Session)
    *   session.greet()
    *   session
    * }}}
    *
    * What it is made of besides, which nothing says lasts as long as `s`, is to be said: the result goes no further
    * than that does. But it is released when `s` ends, which may be after that has: say it only where its `release` can
    * do without it, or bears its having ended.
    * {{{
    * Resource.open[{connection}](new Framed(connection))
    * }}}
    */
  def open[X^](using s: Scope^)[A <: Resource](make: (o: Opening^) ?->{s, X, caps.any} s.Made[A, {o, X}])(using
      a: Async^
  ): A^{s, X} =
    Scope.bracket[X] {
      val opening = new Opening()
      var made: AnyRef | Null = null
      val it =
        try make(using opening).asInstanceOf[A] // unchecked, that it has no `opening`, which is over at once
        finally made = opening.end()
      if made ne it then throw IllegalStateException("Resource.open was given what it did not make")
      it
    }(it => it.release()(using new it.Ending()))
