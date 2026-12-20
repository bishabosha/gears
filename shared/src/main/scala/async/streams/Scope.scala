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
sealed abstract class Scope private[streams] ():
  self: Scope^ =>

  /** What the releases of this scope may use, besides what was opened in it: what whoever began the scope may use, and
    * so what is still there when the scope ends.
    */
  type C >: caps.CapSet <: caps.CapSet^

  /** What releases an `A` opened in this scope: it may use the `A`, what else was opened in the scope, and `C`. */
  type Release[A] = Scope.Releasing[A^{this}, C, caps.CapSet^{this}]

  /** What may be opened in this scope: an `A` made of what was opened in the scope, and of `C`. So nothing that ends
    * before the scope does is held by what the scope says lasts as long as it.
    */
  type Made[A] = Scope.Making[A, C, caps.CapSet^{this}]

  /** Something to do when this scope ends, that opens nothing: it may use what was opened in the scope, and `C`. */
  type Deferred = Scope.Deferring[C, caps.CapSet^{this}]

  // The releases of what was opened, the last added first. Under its own lock.
  private var releases: List[Scope.Ending[C, caps.CapSet^{this}]] = Nil
  private var closed = false

  /** Has `release` performed when this is released, before what was added earlier. */
  private[streams] def add(release: Scope.Ending[C, caps.CapSet^{this}]): Unit = synchronized {
    if closed then throw IllegalStateException("Opened in a scope that has ended: there is nothing to close it")
    releases = release :: releases
  }

  /** A scope whose releases may use what this one's may, and this one. */
  private[streams] def nested(): Scope.Within[C, caps.CapSet^{this}] = new Scope.Of[Scope.Both[C, caps.CapSet^{this}]]()

  /** Has `close` release what `make` opens. */
  private[streams] def opened[A](make: => Made[A])(close: Release[A]): A^{this} =
    val made: A = unsafeAssumePure(make) // unchecked: owned by this scope
    val closing: Release[A] = close
    add(() => (releasing: Async^) ?=> closing(using releasing)(made))
    made

  /** As `opened`, of what is made of `X` too: see `Scope.borrowing`. */
  private[streams] def openedOf[A, X^](make: => Scope.Borrowing[A, C, caps.CapSet^{this}, X])(
      close: Scope.Releasing[A^{this, X}, C, caps.CapSet^{this}]
  ): A^{this, X} =
    val made: A = unsafeAssumePure(make) // unchecked: owned by this scope, and still said to be made of `X`
    val closing: Scope.Releasing[A^{this, X}, C, caps.CapSet^{this}] = close
    add(() => (releasing: Async^) ?=> closing(using releasing)(made))
    made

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

  /** A release of an `A` that may use `S1` and `S2`. A scope's `Release` is this, of what the scope allows: the scope's
    * capture member is given as an argument here, and not written in a capture set of a signature, which the compiler
    * (3.10.1) cannot read before it has checked the scope's class.
    */
  type Releasing[A, S1^, S2^] = (a: Async^) ?->{S1, S2} A ->{a, S1, S2} Unit

  /** An `A` made of `S1` and `S2` (see `Releasing`). */
  type Making[A, S1^, S2^] = A^{S1, S2}

  /** An `A` made of `S1`, `S2` and `X`. */
  type Borrowing[A, S1^, S2^, X^] = A^{S1, S2, X}

  /** Something done at a scope's end that may use `S1` and `S2` (see `Releasing`). */
  type Deferring[S1^, S2^] = (a: Async^) ?->{S1, S2} Unit

  // The same for what the scope keeps of them, and for a scope nested in one: all so that the capture member is never
  // written in braces, here because the formatter cannot read `type C^`, which the braces need.
  private[streams] type Ending[S1^, S2^] = () ->{S1, S2} (a: Async^) ?->{S1, S2} Unit
  private[streams] type Both[S1^, S2^] = caps.CapSet^{S1, S2}
  private[streams] type Within[S1^, S2^] = Of[Both[S1, S2]]^{S1, S2}

  /** A scope whose releases may use `C0`. */
  final class Of[C0^] private[streams] () extends Scope:
    type C = C0

  /** Runs `body` in a new scope, released when `body` completes or throws. What the scope's releases may use is what
    * `body` may: say it (`Scope[R, caps.CapSet^{io}]`) where a release uses something from outside the scope.
    */
  def apply[R, C0^](body: Of[C0]^ ?->{C0} R)(using async: Async^): R =
    val scope: Of[C0]^{C0} = new Of[C0]()
    val result =
      try body(using scope)
      catch
        case NonFatal(e) =>
          try scope.close()
          catch case NonFatal(released) => if released ne e then e.addSuppressed(released)
          throw e
    scope.close()
    result

  /** As `apply`, of a scope whose releases may use `allowed` (and what the scope is begun with, `async`), and what is
    * opened in it may be made of it: for what comes from outside the scope and is used by what is opened in it, which
    * `apply` does not work out.
    * {{{
    * Scope.allowing(plain):
    *   val secure = Scope.bracket(new Wrapped(plain))(_.close())
    * }}}
    */
  def allowing[R](allowed: AnyRef^)(using
      async: Async^
  )(
      body: Of[caps.CapSet^{allowed, async}]^ ?->{allowed, async} R
  ): R = apply[R, caps.CapSet^{allowed, async}](body)

  /** As `allowing`, of two. */
  def allowing[R](one: AnyRef^, other: AnyRef^)(using
      async: Async^
  )(
      body: Of[caps.CapSet^{one, other, async}]^ ?->{one, other, async} R
  ): R = apply[R, caps.CapSet^{one, other, async}](body)

  /** As `allowing`, of three. */
  def allowing[R](one: AnyRef^, other: AnyRef^, third: AnyRef^)(using
      async: Async^
  )(
      body: Of[caps.CapSet^{one, other, third, async}]^ ?->{one, other, third, async} R
  ): R = apply[R, caps.CapSet^{one, other, third, async}](body)

  /** Runs `body` in an inner scope and transfers its resources to the outer scope on success. If `body` throws, the
    * inner scope is released immediately. For acquiring several resources atomically.
    */
  def extend[A, X^](body: (inner: Scope^) ?=> A^{inner, X})(using outer: Scope^, async: Async^): A^{outer, X} =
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
  def bracket[A](using s: Scope^)(make: => s.Made[A])(close: s.Release[A])(using a: Async^): A^{s} =
    s.opened[A](make)(close)

  /** Has `last` done when `s` ends, before what was opened earlier in it is released. For what must be done with what a
    * scope holds and opens nothing itself; it may use what `close` of `bracket` may.
    */
  def defer(using s: Scope^)(last: s.Deferred)(using a: Async^): Unit =
    s.deferred(last)

  /** As `bracket`, of a resource made of `from` too, which nothing says lasts as long as `s`: the result is still said
    * to be made of `from`, so it goes no further than `from` does. But `close` is given it when `s` ends, which may be
    * after `from` has: use this only where `close` can do without `from`, or bears its having ended.
    */
  def borrowing[A](using
      s: Scope^
  )(from: AnyRef^)(make: => Borrowing[A, s.C, caps.CapSet^{s}, caps.CapSet^{from}])(
      close: Releasing[A^{s, from}, s.C, caps.CapSet^{s}]
  )(using a: Async^): A^{s, from} =
    s.openedOf[A, caps.CapSet^{from}](make)(close)
