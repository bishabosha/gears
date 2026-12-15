package gears.async.streams

import gears.async.Async
import gears.async.uninterruptible

import scala.util.control.NonFatal

import language.experimental.captureChecking
import caps.unsafe.unsafeAssumePure

/** Where things that are opened and must be closed are open: a socket, a pool, a server made of both. What is opened in
  * a scope is closed when the scope ends, the last opened first, and each of them whatever became of the others.
  * {{{
  * Scope:
  *   val server = tcp.bind(address) // open from here
  *   val client = tcp.connect(server.address)
  *   ...
  * // both closed here, the client first
  * }}}
  * There is no value that stands for something not yet opened: what opens takes the scope it opens in, implicitly, and
  * returns the thing itself, open. A release runs to its end even if whoever ends the scope has been cancelled.
  *
  * This file is capture checked. To code that is too, what is opened is lent: its type says which scope it was opened
  * in (`A^{s}`), and it cannot be returned, kept or closed over beyond that scope.
  */
final class Scope private[streams] ():
  private[streams] val releases = Releases()

object Scope:

  /** Runs `body` in a `Scope` of its own. However `body` exits, the `Scope` will close and any opened resources will be
    * closed in reverse open order.
    */
  def apply[R](body: Scope^ ?=> R)(using async: Async^): R =
    val scope = new Scope()
    val result =
      try body(using scope)
      catch
        case NonFatal(e) =>
          try scope.releases.close()
          catch case NonFatal(released) => if released ne e then e.addSuppressed(released)
          throw e
    scope.releases.close()
    result

  /** Opens more resources into the outer `Scope`, the inner result captures the scope's lifetime.
    *
    * This method is useful for composing multiple `bracket` calls where all must succeed to return a composed result,
    * where rollback is desireable to prevent leaking when re-attempts are needed.
    *
    * An inner `Scope` is given to `body`: if there is a failure, then resources opened within `body` are dropped, and
    * close handles are executed on them in reverse open order. Otherwise with no failure the lifetimes of opened
    * resources are comitted to the outer `Scope`. cleaning up each opened resource on failure.
    */
  def extend[A, C^](body: (inner: Scope^) ?=> A^{inner, C})(using outer: Scope^, async: Async^): A^{outer, C} =
    val own = new Scope()
    // Trusted: the value is of the block's own scope, which lasts as long as the enclosing one does.
    val value: A^{C} =
      try body(using own)
      catch
        case NonFatal(e) =>
          try own.releases.close()
          catch case NonFatal(released) => if released ne e then e.addSuppressed(released)
          throw e
    outer.releases.add(() => own.releases.close())
    value

  /** What `make` makes, closed by `close` when the scope ends, after everything opened in the scope later.
    *
    * This is the only way to have something done when a scope ends: there is no release that is not some value's, and
    * the value comes back as the scope's (`A^{s}`). So an opener that is capture checked cannot leave the scope out of
    * its result: what it returns is made of what `bracket` gave it.
    */
  def bracket[A](using s: Scope^)(make: => A^)(close: (a: Async^) ?=> A^{s} ->{a} Unit)(using a: Async^): A^{s} =
    val made: A = unsafeAssumePure(make) // trusted: the scope's own from here on
    val closeWith: (Async^, A) => Unit = (releasing, value) => close(using releasing)(value)
    val closing = unsafeAssumePure(closeWith) // trusted: kept until released
    s.releases.add(() => (releasing: Async^) ?=> closing(releasing, made))
    made
