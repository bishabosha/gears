package gears.async.streams

import gears.async.Async
import gears.async.CompletionGroup
import gears.async.Future
import gears.async.uninterruptible

import scala.util.Success
import scala.util.control.NonFatal

import language.experimental.captureChecking
import language.experimental.separationChecking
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
sealed abstract class Scope private[streams] () extends caps.SharedCapability:
  self: Scope^ =>

  /** What the releases of this scope may use, besides what was opened in it: what whoever began the scope may use, and
    * so what is still there when the scope ends.
    */
  type C^

  /** What may be opened in this scope: an `A` made of what was opened in the scope, of `C`, and of `X`, which is said
    * where it is opened. So nothing that ends before the scope does is held, unsaid, by what is opened in it.
    */
  type Made[A, X^] = Scope.Making[A, C, {this}, X]

  /** What releases such an `A`: it may use the `A`, what else was opened in the scope, and `C`. */
  type Release[A, X^] = Scope.Releasing[A^{this, X}, C, {this}]

  /** Something to do when this scope ends, that opens nothing: it may use what was opened in the scope, and `C`. */
  type Deferred = Scope.Deferring[C, {this}]

  // What is to be done when this ends, the last added first. Under its own lock.
  @untrackedCaptures private var releases: List[Scope.Last[{C, this}]^{C, this}] = Nil
  @untrackedCaptures private var closed = false
  @untrackedCaptures private var over = false // closed, and all of it done
  // What whoever else closes this waits for while it is being closed: there only if someone does.
  @untrackedCaptures private var ending: Future.Promise[Unit] | Null = null

  /** Has `last` done when this is released, before what was added earlier. In a scope that has ended, as one may while
    * something is being opened in it, it is done at once, since nothing else will do it, and then this fails.
    */
  private[streams] def add(last: Deferred)(using Async^): Unit = register(Scope.Last[{C, this}](null, last))

  private def register(last: Scope.Last[{C, this}]^{C, this})(using Async^): Unit =
    val taken = synchronized:
      if !closed then releases = last :: releases
      !closed
    if !taken then
      val ended = IllegalStateException("Opened in a scope that has ended")
      try uninterruptible(last.doing)
      catch case NonFatal(e) => ended.addSuppressed(e)
      throw ended

  /** Has `close` release what `make` opens. */
  private[streams] def opened[A, X^](make: => Made[A, X])(close: Release[A, X])(using Async^): A^{this, X} =
    val made: A = unsafeAssumePure(make) // unchecked: owned by this scope, and still said to be made of `X`
    val closing: Release[A, X] = close
    add(closing(made))
    made

  /** A scope whose releases may use what this one's may, and this one. */
  private[streams] def nested(): Scope.Of[{C, this}]^{C, this} =
    unsafeAssumePure(new Scope.Of[{C, this}]()) // unchecked: made of nothing, and released by this scope

  /** Begins a scope within this one, which is released with it, unless `end` releases it before. */
  private[streams] def begin()(using Async^): Scope^{this} =
    val inner: Scope^{} = unsafeAssumePure(nested()) // unchecked: owned by this scope
    register(Scope.Last[{C, this}](inner, inner.close()))
    inner

  /** Releases `inner`, which `begin` began: this one holds it no more. */
  private[streams] def end(inner: Scope^)(using Async^): Unit =
    try inner.close()
    finally synchronized { releases = releases.filterNot(_.scope eq inner) }

  /** As `opened`, of a resource, which `make` makes with the `Opening` it is given, and its own `release` releases. */
  private[streams] def resource[A <: Resource, X^](make: (o: Opening^) ?=> Made[A, {o, X}])(using Async^): A^{this, X} =
    opened[A, X] {
      val opening = new Opening()
      var made: AnyRef | Null = null
      val it: A =
        try unsafeAssumePure(make(using opening)) // unchecked: `opening` is over at once
        finally made = opening.end()
      if made ne it then throw IllegalStateException("Resource.open was given what it did not make")
      it
    }(it => it.release()(using new it.Ending()))

  /** Releases all of it, the last acquired first, each whatever the others did: the first failure is thrown once all
    * have been tried, with the others suppressed in it. Nothing more is taken.
    */
  private[streams] def close()(using Async^): Unit =
    val (left, elsewhere) = synchronized {
      if over then (Nil, null)
      else if closed then
        if ending == null then ending = Future.Promise[Unit]()
        (Nil, ending)
      else
        closed = true
        val all = releases
        releases = Nil
        (all, null)
    }
    if elsewhere != null then elsewhere.asFuture.await
    else release(left)

  private def release(all: List[Scope.Last[{C, this}]^{C, this}])(using Async^): Unit =
    var left = all
    var failure: Throwable | Null = null
    while left.nonEmpty do
      // A release is not cut short: if whoever releases has been cancelled, as a server being stopped is, what the
      // release does that waits, a graceful close, is still done.
      try uninterruptible(left.head.doing)
      catch case e: Throwable => if failure == null then failure = e else failure.addSuppressed(e)
      left = left.tail
    val waiting = synchronized {
      over = true
      ending
    }
    if waiting != null then waiting.complete(Success(()))
    if failure != null then throw failure

  /** Does `body`, which opens things in this: if it fails they are released, and what that fails with is suppressed in
    * the failure.
    */
  private[streams] inline def releasedIfFailing[A](inline body: A)(using Async^): A =
    try body
    catch
      case e: Throwable if Scope.released(e) =>
        try close()
        catch case NonFatal(released) => if released ne e then e.addSuppressed(released)
        throw e

object Scope:

  // What a scope's `Release`, `Made` and `Deferred` are, of what the scope allows: the scope's capture member is given
  // as an argument here, and not written in a capture set there, which the compiler (3.10.1) cannot read where a
  // signature that names one of them is checked before the scope's class is.
  type Releasing[A, S1^, S2^] = (a: Async^) ?->{S1, S2} A ->{a, S1, S2} Unit
  type Making[A, S1^, S2^, X^] = A^{S1, S2, X}
  type Deferring[S1^, S2^] = (a: Async^) ?->{S1, S2} Unit

  /** A scope whose releases may use `X`. */
  final class Of[X^] private[streams] () extends Scope:
    type C = X

  /** What a scope does as it ends: `scope`'s release, if that is a scope within it. */
  private final class Last[X^](val scope: Scope^{} | Null, last: (a: Async^) ?->{X} Unit):
    def doing(using a: Async^): Unit = last(using a)

  /** Whether a scope whose body was left with `e` is released: however it was left, as by an interrupt or a `return`
    * from within it, but where the machine itself has failed, and can be asked for nothing more.
    */
  private[streams] def released(e: Throwable): Boolean = !e.isInstanceOf[VirtualMachineError]

  /** Runs `body` in a new scope, released when `body` completes or throws. What the scope's releases may use is what
    * `body` may: say it (`Scope.allowing[{io}]`) where a release uses something from outside the
    * scope.
    */
  def apply[X^](using a: Async^)[R](body: Of[X]^ ?->{X} R): R =
    val scope = new Of[X]()
    val result = scope.releasedIfFailing(body(using scope))
    scope.close()
    result

  /** As `apply`, of a scope whose releases may use `X` (and what the scope is begun with), and what is opened in it
    * may be made of it: for what comes from outside the scope and is used by what is opened in it, which `apply` does
    * not work out.
    * {{{
    * Scope.allowing[{plain}]:
    *   val secure = Scope.bracket(new Wrapped(plain))(_.close())
    * }}}
    */
  def allowing[X^](using a: Async^)[R](body: Of[{X, a}]^ ?->{X, a} R): R =
    Scope.apply[{X, a}](body)

  /** Runs `body` in an inner scope and transfers its resources to the outer scope on success. If `body` throws, the
    * inner scope is released immediately. For acquiring several resources atomically.
    *
    * What the value is made of besides, from outside of `body`, may be said, and is worked out where it is not:
    * {{{
    * Scope.extend[{source}]:
    *   val reader = Resource.open(new Reader)
    *   Resource.open[{source}](new Decoded(source, reader)) // released before `reader`
    * }}}
    */
  def extend[X^](using Async^)[A](body: (inner: Scope^) ?=> A^{inner, X})(using outer: Scope^): A^{outer, X} =
    val own = outer.nested()
    // Unchecked: `inner` is widened to `outer`, which now owns its releases.
    outer.opened[A, X](own.releasedIfFailing(unsafeAssumePure(body(using own))))(_ => own.close())

  /** Acquires a resource with `make` and registers `close` as its release. The only way to register a release: the
    * result is typed `A^{s}`, so the scope cannot be dropped from the type of whatever is built on it. What `close` may
    * use is the resource, what else was opened in `s`, and what `s` says its releases may (`s.C`).
    *
    * What the resource is made of besides, which nothing says lasts as long as `s`, is to be said: the result goes no
    * further than that does. But `close` is given it when `s` ends, which may be after that has: say it only where
    * `close` can do without it, or bears its having ended.
    * {{{
    * Scope.bracket[{pool}](pool.take())(_.giveBack())
    * }}}
    */
  def bracket[X^](using s: Scope^)[A](make: ->{s, X, caps.any} s.Made[A, X])(close: s.Release[A, X])(using
      a: Async^
  ): A^{s, X} =
    s.opened[A, X](make)(close)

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
    * {{{
    * Scope.defer(println("over"))
    * }}}
    */
  def defer(using s: Scope^)(last: s.Deferred)(using a: Async^): Unit =
    s.add(last)
