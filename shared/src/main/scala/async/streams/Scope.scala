package gears.async.streams

import gears.async.Async
import gears.async.CompletionGroup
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

  /** What makes an `A` that is opened in this scope, with the `Opening` that takes: see `Resource.open`. */
  type Opens[A] = (o: Opening^) ?=> MadeOf[A, {o}]

  /** As `Opens`, of what is made of `X` too: see `Resource.borrowing`. */
  type OpensOf[A, X^] = (o: Opening^) ?=> MadeOf[A, {o, X}]

  /** Something to do when this scope ends, that opens nothing: it may use what was opened in the scope, and `C`. */
  type Deferred = Scope.Deferring[C, {this}]

  // The releases of what was opened, the last added first. Under its own lock.
  private var releases: List[() ->{C, this} (a: Async^) ?->{C, this} Unit] = Nil
  private var closed = false

  /** Has `release` performed when this is released, before what was added earlier. */
  private[streams] def add(release: () ->{C, this} (a: Async^) ?->{C, this} Unit): Unit = synchronized {
    if closed then throw IllegalStateException("Opened in a scope that has ended: there is nothing to close it")
    releases = release :: releases
  }

  /** As `add`, of the release of something that is open already: in a scope that has ended, as one that ends while it is
    * being opened, it is performed at once, since nothing else will, and then this fails.
    */
  private[streams] def addOr(release: () ->{C, this} (a: Async^) ?->{C, this} Unit)(using Async^): Unit =
    try add(release)
    catch
      case ended: IllegalStateException =>
        try uninterruptible(release())
        catch case NonFatal(e) => ended.addSuppressed(e)
        throw ended

  /** A scope whose releases may use what this one's may, and this one. */
  private[streams] def nested(): Scope.Of[{C, this}]^{C, this} = new Scope.Of[{C, this}]()

  /** Has `close` release what `make` opens. */
  private[streams] def opened[A](make: => Made[A])(close: Release[A])(using Async^): A^{this} =
    val made: A = unsafeAssumePure(make) // unchecked: owned by this scope
    val closing: Release[A] = close
    addOr(() => (releasing: Async^) ?=> closing(using releasing)(made))
    made

  /** As `opened`, of what is made of `X` too: see `Scope.borrowing`. */
  private[streams] def openedOf[A, X^](make: => MadeOf[A, X])(close: ReleaseOf[A, X])(using Async^): A^{this, X} =
    val made: A = unsafeAssumePure(make) // unchecked: owned by this scope, and still said to be made of `X`
    val closing: ReleaseOf[A, X] = close
    addOr(() => (releasing: Async^) ?=> closing(using releasing)(made))
    made

  /** Has what `make` makes released when this is, by the one token that releases it. In a scope that has ended it is
    * released at once, there being nothing else to do it, and the failure thrown.
    */
  private[streams] def resource[A <: Resource, X^](make: OpensOf[A, X])(using Async^): A^{this, X} =
    val opening = new Opening()
    val it: A =
      try unsafeAssumePure(make(using opening)) // unchecked: owned by this scope, and `opening` is soon over
      catch
        case e: Throwable =>
          opening.ends(null)
          throw e
    if !opening.ends(it) then throw IllegalStateException("Resource.open was given what it did not make")
    addOr(() => (releasing: Async^) ?=> it.release()(using new it.Ending(), releasing))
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

  /** A scope whose releases may use `C0`. */
  final class Of[C0^] private[streams] () extends Scope:
    type C = C0

  /** A scope that is no body's: whoever makes it releases it, and its releases use nothing but what is opened in it. */
  private[streams] def alone(): Of[{}] = new Of[{}]()

  /** Whether a scope whose body was left with `e` is released: however it was left, as by an interrupt or a `return`
    * from within it, but where the machine itself has failed, and can be asked for nothing more.
    */
  private[streams] def released(e: Throwable): Boolean = !e.isInstanceOf[VirtualMachineError]

  /** Runs `body` in a new scope, released when `body` completes or throws. What the scope's releases may use is what
    * `body` may: say it (`Scope.allowing[{io}]`, or `Scope[R, {io}]`) where a release uses something from outside the
    * scope.
    */
  def apply[R, C0^](body: Of[C0]^ ?->{C0} R)(using async: Async^): R =
    val scope: Of[C0]^{C0} = new Of[C0]()
    val result =
      try body(using scope)
      catch
        case e: Throwable if Scope.released(e) =>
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
    *
    * What the value is made of besides, from outside of `body`, may be said, and is worked out where it is not:
    * {{{
    * Scope.extend[{source}]:
    *   val reader = Resource.open(new Reader)
    *   Resource.borrowing[{source}](new Decoded(source, reader)) // released before `reader`
    * }}}
    */
  def extend[X^](using Async^)[A](body: (inner: Scope^) ?=> A^{inner, X})(using outer: Scope^): A^{outer, X} =
    val own = outer.nested()
    // Unchecked: `inner` is widened to `outer`, which now owns its releases.
    val value: A^{X} =
      try unsafeAssumePure(body(using own))
      catch
        case e: Throwable if Scope.released(e) =>
          try own.close()
          catch case NonFatal(released) => if released ne e then e.addSuppressed(released)
          throw e
    outer.addOr(() => own.close())
    value

  /** Acquires a resource with `make` and registers `close` as its release. The only way to register a release: the
    * result is typed `A^{s}`, so the scope cannot be dropped from the type of whatever is built on it. What `close` may
    * use is the resource, what else was opened in `s`, and what `s` says its releases may (`s.C`).
    */
  def bracket[A](using s: Scope^)(make: => s.Made[A])(close: s.Release[A])(using a: Async^): A^{s} =
    s.opened[A](make)(close)

  /** What futures are spawned with that go on until `s` ends, whatever group they are spawned in: they are cancelled
    * then, and waited for, before what was opened earlier in `s` is released.
    * {{{
    * def heartbeat(connection: Connection)(using Scope, Async): Unit =
    *   given Async.Spawn = Scope.spawning()
    *   Future(connection.ping()) // goes on after this returns
    * }}}
    * It is for spawning, and not for waiting: a wait with it is cancelled when `s` ends, and not with its caller.
    */
  def spawning()(using s: Scope^, a: Async^): Async.Spawn^{s, a} =
    // Not linked to the caller's group, which may end before the scope does.
    val group = bracket(CompletionGroup())(Async.cancelAndWaitGroup(_))
    Async.spawningIn(group)

  /** Has `last` done when `s` ends, before what was opened earlier in it is released. For what must be done with what a
    * scope holds and opens nothing itself; it may use what `close` of `bracket` may.
    */
  def defer(using s: Scope^)(last: s.Deferred)(using a: Async^): Unit =
    s.deferred(last)

  /** As `bracket`, of a resource made of `X` too, which nothing says lasts as long as `s`: the result is still said to
    * be made of `X`, so it goes no further than any of `X` does. But `close` is given it when `s` ends, which may be
    * after they have: use this only where `close` can do without them, or bears their having ended.
    * {{{
    * Scope.borrowing[{pool}](pool.take())(_.giveBack())
    * }}}
    */
  def borrowing[X^](using s: Scope^)[A](make: => s.MadeOf[A, X])(close: s.ReleaseOf[A, X])(using a: Async^): A^{s, X} =
    s.openedOf[A, X](make)(close)
