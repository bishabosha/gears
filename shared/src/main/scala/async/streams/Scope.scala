package gears.async.streams

import gears.async.Async
import gears.async.uninterruptible

import scala.util.control.NonFatal

import language.experimental.captureChecking
import caps.unsafe.unsafeAssumePure

/** A resource scope. Resources acquired in it are released when it ends, in reverse acquisition order. All releases
  * run, regardless of failure of another or cancellation of the caller.
  * {{{
  * Scope:
  *   val server = tcp.bind(address)
  *   val client = tcp.connect(server.address)
  *   ...
  * // client released, then server
  * }}}
  * Under capture checking a resource is typed `A^{s}` for its scope `s`, and cannot escape it.
  */
final class Scope[C^] private[streams] ():
  private[streams] val releases = Releases[{C, this}]()

object Scope:

  /** Runs `body` in a new scope, released when `body` completes or throws. */
  def apply[R, C^](body: Scope[C]^ ?->{C} R)(using async: Async^): R =
    val scope = new Scope[C]()
    val result =
      try body(using scope)
      catch
        case NonFatal(e) =>
          try scope.releases.close()
          catch case NonFatal(released) => if released ne e then e.addSuppressed(released)
          throw e
    scope.releases.close()
    result

  /** Runs `body` in an inner scope and transfers its resources to the outer scope on success. If `body` throws, the
    * inner scope is released immediately. For acquiring several resources atomically.
    */
  def extend[A, C^](body: (inner: Scope[C]^) ?-> A^{inner, C})(using outer: Scope[C]^, async: Async^): A^{outer, C} =
    val own = new Scope()
    // Unchecked: `inner` is widened to `outer`, which now owns its releases.
    val value: A^{C} =
      try body(using own)
      catch
        case NonFatal(e) =>
          try own.releases.close()
          catch case NonFatal(released) => if released ne e then e.addSuppressed(released)
          throw e
    outer.releases.add(() => own.releases.close())
    value

  /** Acquires a resource with `make` and registers `close` as its release. The only way to register a release: the
    * result is typed `A^{s}`, so the scope cannot be dropped from the type of whatever is built on it.
    */
  def bracket[A, C^](using s: Scope[C]^)(make: => A^)(close: A^{s} ->{s, C} Async^ ?=> Unit)(using a: Async^): A^{s} =
    val made: A = make // unchecked: owned by `s`
    val closeWith: (Async^, A) => Unit = (releasing, value) => close(value)(using releasing)
    val closing = closeWith // unchecked: held until `s` is released
    s.releases.add(() => (releasing: Async^) ?=> closing(releasing, made))
    made

  def defer[C^](using s: Scope[C]^)(close: Async^ ?->{s, C} Unit)(using a: Async^): Unit =
    // val made: A = unsafeAssumePure(make) // unchecked: owned by `s`
    val closeWith: (Async^) => Unit = (releasing) => close(using releasing)
    val closing = closeWith // unchecked: held until `s` is released
    s.releases.add(() => (releasing: Async^) ?=> closing(releasing))
