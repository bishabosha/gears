package gears.async.streams

import gears.async.Async
import gears.async.uninterruptible

import scala.util.control.NonFatal

import language.experimental.captureChecking
import language.experimental.separationChecking
import caps.any
import caps.unsafe.{unsafeAssumePure, untrackedCaptures}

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
sealed abstract class Scope private[streams] ():
  self: Scope^ =>

  /** What the releases of this scope may use, besides what was opened in it: what whoever began the scope may use, and
    * so what is still there when the scope ends.
    */
  type C^

  /** What releases an `A` opened in this scope: it may use the `A`, what else was opened in the scope, and `C`. */
  type Release[A] = Scope.Releasing[A^{this}, C, {this}]

  /** What may be opened in this scope: an `A` made of what was opened in the scope, and of `C`. So nothing that ends
    * before the scope does is held by what the scope says lasts as long as it.
    */
  type Made[A] = Scope.Making[A, C, {this}, {}]

  /** As `Made` and `Release`, of what is made of `X` too: see `Scope.borrowing`. */
  type MadeOf[A, X^] = Scope.Making[A, C, {this}, X]
  type ReleaseOf[A, X^] = Scope.Releasing[A^{this, X}, C, {this}]

  /** Something to do when this scope ends, that opens nothing: it may use what was opened in the scope, and `C`. */
  type Deferred = Scope.Deferring[C, {this}]

  // The releases of what was opened, the last added first. Under its own lock.
  @untrackedCaptures private var releases: List[() ->{C, this} (a: Async^) ?->{C, this} Unit] = Nil
  @untrackedCaptures private var closed = false

  /** Has `release` performed when this is released, before what was added earlier. */
  private[streams] def add(release: () ->{C, this} (a: Async^) ?->{C, this} Unit): Unit = synchronized {
    if closed then throw IllegalStateException("Opened in a scope that has ended: there is nothing to close it")
    releases = release :: releases
  }

  /** A scope whose releases may use what this one's may, and this one. */
  private[streams] def nested(): Scope.Of[{C, this}]^{C, this} = new Scope.Of[{C, this}]()

  /** Has `close` release `it`. */
  private[streams] def opened[A](it: Made[A])(close: Release[A]): A^{this} =
    val made: A = unsafeAssumePure(it) // unchecked: owned by this scope
    val closing: Release[A] = close
    add(() => (releasing: Async^) ?=> closing(using releasing)(made))
    made

  /** As `opened`, of what is made of `X` too: see `Scope.borrowing`. */
  private[streams] def openedOf[A, X^](it: MadeOf[A, X])(close: ReleaseOf[A, X]): A^{this, X} =
    val made: A = unsafeAssumePure(it) // unchecked: owned by this scope, and still said to be made of `X`
    val closing: ReleaseOf[A, X] = close
    add(() => (releasing: Async^) ?=> closing(using releasing)(made))
    made

  /** Has `made`, which is this scope's from here on, closed when this is released. In a scope that has ended it is
    * closed at once, being no one else's, and the failure thrown.
    */
  private[streams] def owned[A <: Scope.Owned](consume made: A^)(using Async^): A^{this} =
    val it: A = unsafeAssumePure(made) // unchecked: this scope's alone, as whoever had it gave it up
    try add(() => (releasing: Async^) ?=> unsafeAssumePure(it).close()(using releasing))
    catch
      case ended: IllegalStateException =>
        try uninterruptible(unsafeAssumePure(it).close())
        catch case NonFatal(e) => ended.addSuppressed(e)
        throw ended
    it

  /** Has `last` done when this is released. */
  private[streams] def deferred(last: Deferred): Unit =
    val doing: Deferred = last
    add(() => (releasing: Async^) ?=> doing(using releasing))

  /** Releases all of it, the last acquired first, each whatever the others did: the first failure is thrown once all
    * have been tried, with the others suppressed in it. Nothing more is taken.
    */
  private[streams] def close()(using Async^): Unit =
    var left = synchronized {
      closed = true
      val all = releases
      releases = Nil
      all
    }
    var failure: Throwable | Null = null
    while left.nonEmpty do
      // A release is not cut short: if whoever releases has been cancelled, as a server being stopped is, what the
      // release does that waits, a graceful close, is still done.
      try uninterruptible(left.head())
      catch case e: Throwable => if failure == null then failure = e else failure.addSuppressed(e)
      left = left.tail
    if failure != null then throw failure

object Scope:

  // What a scope's `Release`, `Made` and `Deferred` are, of what the scope allows: the scope's capture member is given
  // as an argument here, and not written in a capture set there, which the compiler (3.10.1) cannot read where a
  // signature that names one of them is checked before the scope's class is.
  type Releasing[A, S1^, S2^] = (a: Async^) ?->{S1, S2} A ->{a, S1, S2} Unit
  type Making[A, S1^, S2^, X^] = A^{S1, S2, X}
  type Deferring[S1^, S2^] = (a: Async^) ?->{S1, S2} Unit

  /** What is ended by closing it, once: whoever closes it must have it to themselves, and has it no more. Where
    * separation is checked (`import language.experimental.separationChecking`), nothing uses it, or what is made of
    * it, after that, and what is only lent to someone is not closed by them.
    */
  trait Owned:
    consume def close()(using Async^): Unit

  /** A scope whose releases may use `C0`. */
  final class Of[C0^] private[streams] () extends Scope:
    type C = C0

  /** A scope that is no body's: whoever makes it releases it, and its releases use nothing but what is opened in it. */
  private[streams] def alone(): Of[{}] = new Of[{}]()

  /** Runs `body` in a new scope, released when `body` completes or throws. What the scope's releases may use is what
    * `body` may: say it (`Scope.allowing[{io}]`, or `Scope[R, {io}]`) where a release uses something from outside the
    * scope. The `Async` it is begun with is among that, so that a body using it is not taken for one apart from it.
    */
  def apply[R, C0^](body: Of[C0]^ ?->{C0} R)(using async: Async^{C0}): R =
    val scope: Of[C0] = unsafeAssumePure(new Of[C0]()) // unchecked: `body` alone uses it, until it is closed
    val result =
      try body(using scope)
      catch
        case NonFatal(e) =>
          try scope.close()
          catch case NonFatal(released) => if released ne e then e.addSuppressed(released)
          throw e
    scope.close()
    result

  /** As `apply`, of a scope whose releases may use `C0` (and what the scope is begun with), and what is opened in it
    * may be made of it: for what comes from outside the scope and is used by what is opened in it, which `apply` does
    * not work out.
    * {{{
    * Scope.allowing[{plain}]:
    *   val secure = Scope.bracket(new Wrapped(plain))(_.close())
    * }}}
    */
  def allowing[C0^](using async: Async^)[R](body: Of[{C0, async}]^ ?->{C0, async} R): R =
    Scope.apply[R, {C0, async}](body)

  /** Runs `body` in an inner scope and transfers its resources to the outer scope on success. If `body` throws, the
    * inner scope is released immediately. For acquiring several resources atomically.
    */
  def extend[A, X^, B^](body: (inner: Scope^) ?->{B} A^{inner, X})(using outer: Scope^, async: Async^{B}): A^{outer, X} =
    val own = outer.nested()
    // Unchecked: `inner` is widened to `outer`, which now owns its releases.
    val value: A^{X} =
      try unsafeAssumePure(body(using own))
      catch
        case NonFatal(e) =>
          try own.close()
          catch case NonFatal(released) => if released ne e then e.addSuppressed(released)
          throw e
    outer.add(() => own.close())
    value

  /** Acquires a resource with `make` and registers `close` as its release. The only way to register a release: the
    * result is typed `A^{s}`, so the scope cannot be dropped from the type of whatever is built on it. What `close` may
    * use is the resource, what else was opened in `s`, and what `s` says its releases may (`s.C`).
    */
  def bracket[A](using s: Scope^)(made: s.Made[A])(close: s.Release[A])[S^](using a: Async^{S}): A^{s} =
    s.opened[A](made)(close)

  /** Gives `made` to `s`, which closes it when it ends. Whoever had it has it no more: where separation is checked, it
    * is used from here on only as the result, which goes no further than `s` does and which no one but `s` closes, and
    * what was only lent, or is another scope's, is not to be given.
    * {{{
    * val connection = Scope.own(open(address))
    * }}}
    */
  def own[A <: Owned](using s: Scope^)(consume made: A^)[S^](using a: Async^{S}): A^{s} =
    s.owned[A](made)

  /** Has `last` done when `s` ends, before what was opened earlier in it is released. For what must be done with what a
    * scope holds and opens nothing itself; it may use what `close` of `bracket` may.
    */
  def defer(using s: Scope^)(last: s.Deferred)[S^](using a: Async^{S}): Unit =
    s.deferred(last)

  /** As `bracket`, of a resource made of `from` too, which nothing says lasts as long as `s`: the result is still said
    * to be made of `from`, so it goes no further than `from` does. But `close` is given it when `s` ends, which may be
    * after `from` has: use this only where `close` can do without `from`, or bears its having ended.
    */
  def borrowing[A](from: AnyRef^)(using s: Scope^{any, from})(made: s.MadeOf[A, {from}])(close: s.ReleaseOf[A, {from}])[S^](using
      a: Async^{S}
  ): A^{s, from} =
    s.openedOf[A, {from}](made)(close)
