package gears.async.streams

import gears.async.Async
import gears.async.CompletionGroup
import gears.async.Future
import gears.async.io.ClosedChannelException
import gears.async.uninterruptible

import java.util.concurrent.CancellationException
import scala.util.{Failure, Success}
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
sealed abstract class Scope private[Scope] (group: CompletionGroup) extends caps.SharedCapability:
  self: Scope^ =>

  /** What the releases of this scope may use, besides what was opened in it: what whoever began the scope may use, and
    * so what is still there when the scope ends.
    */
  type C^

  /** What may be opened in this scope: an `A` made of what was opened in the scope, of `C`, and of `X`, which is said
    * where it is opened. So nothing that ends before the scope does is held, unsaid, by what is opened in it.
    */
  type Made[A, X^] = Scope.Making[A, C, {this}, X]

  /** What makes such an `A`, which may be a capability, new with it: it may use what was opened in the scope, `C` and
    * `X`, and nothing else, as the type of a new capability does not say what it is made of.
    */
  type Make[A, X^] = Scope.MakingNew[A, C, {this}, X]

  /** As `Make`, of a resource, which is made with an `Opening`. */
  type MakeResource[A, X^] = Scope.MakingResource[A, C, {this}, X]

  /** What releases such an `A`: it may use the `A`, what else was opened in the scope, and `C`. */
  type Release[A, X^] = Scope.Releasing[A^{this, X}, C, {this}]

  /** Something to do when this scope ends, that opens nothing: it may use what was opened in the scope, and `C`. */
  type Deferred = Scope.Deferring[C, {this}]

  /** A scope within this one: its releases may use what this one's may, and what was opened in this. */
  type Inner = Scope.Within[C, {this}]

  /** Has `last` done when this ends, before what was added earlier. In a scope that has ended, as one may while
    * something is being opened in it, it is done at once, since nothing else will do it, and then this fails.
    */
  private[Scope] def add(last: Deferred)(using Async^): Unit =
    if !group.defer(last) then
      val ended = IllegalStateException("Opened in a scope that has ended")
      try uninterruptible(last)
      catch case NonFatal(e) => ended.addSuppressed(e)
      throw ended

  /** Has `close` release `it`, just opened. That is this scope's from then on, and is typed so: no longer for what it
    * was lent by as it was made.
    */
  private[Scope] def opened[A, X^](it: Made[A, {X, caps.any}])(close: Release[A, X])(using Async^): A^{this, X} =
    val made: A = unsafeAssumePure(it) // unchecked: this scope's, and still said to be made of `X`
    val closing: Release[A, X] = close
    add(closing(made))
    made

  /** A scope within this one, whose releases may use `X`: what this one's may, and this one, or less. */
  private[Scope] def nested[X^ <: {C, this}](): Scope.Of[X]^{this} =
    // Unchecked: made of nothing, and released by this scope.
    unsafeAssumePure(new Scope.Of[X](CompletionGroup()))

  /** One whose releases may use all of that. */
  private[Scope] def inner(): Inner^{this} = nested[{C, this}]()

  /** As `Scope.living`, of such a scope. */
  private[Scope] def innerLiving[A](group: CompletionGroup^)(using a: Async^)[B^](
      body: (s: Inner^, own: Async^) ?->{B} A
  ): (A, Future[Unit]) = Scope.living[{C, this}, A](group)(body)

  /** Releases all of it, the last acquired first. */
  private[Scope] def close()(using Async^): Unit = group.end()

  /** Does `body`, which opens things in this: if it fails they are released, and what that fails with is suppressed in
    * the failure.
    */
  private[Scope] inline def releasedIfFailing[A](inline body: A)(using Async^): A =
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
  type MakingNew[A, S1^, S2^, X^] = (a: Async^) ?->{S1, S2, X} A^{caps.fresh, S1, S2, X}
  type MakingResource[A, S1^, S2^, X^] = (o: Opening^) ?->{S1, S2, X} A^{caps.fresh, o, S1, S2, X}
  type Deferring[S1^, S2^] = (a: Async^) ?->{S1, S2} Unit
  type Within[S1^, S2^] = Of[{S1, S2}]

  /** A scope whose releases may use `X`. */
  final class Of[X^] private[Scope] (group: CompletionGroup) extends Scope(group):
    type C = X

  /** Whether a scope whose body was left with `e` is released: however it was left, as by an interrupt or a `return`
    * from within it, but where the machine itself has failed, and can be asked for nothing more.
    */
  private[Scope] def released(e: Throwable): Boolean = !e.isInstanceOf[VirtualMachineError]

  /** Runs `body` in a new scope, released when `body` completes or throws. What the scope's releases may use is what
    * `body` may: say it (`Scope.allowing[{io}]`) where a release uses something from outside the
    * scope.
    */
  def apply[X^](using a: Async^)[R](body: (Of[X]^, Async.Spawn^) ?->{X} R): R = run[X](body)

  /** As `apply`, where `body` may use more than the scope's releases may. */
  private[streams] def run[X^](using a: Async^)[R, B^](body: (Of[X]^, Async.Spawn^) ?->{B} R): R =
    val group = CompletionGroup().link()
    Async.withNewCompletionGroup(group)(spawn ?=> body(using new Of[X](group), spawn))

  /** As `apply`, of a scope whose releases may use `X` (and what the scope is begun with), and what is opened in it
    * may be made of it: for what comes from outside the scope and is used by what is opened in it, which `apply` does
    * not work out.
    * {{{
    * Scope.allowing[{plain}]:
    *   val secure = Scope.bracket(new Wrapped(plain))(_.close())
    * }}}
    */
  def allowing[X^](using a: Async^)[R](body: (Of[{X, a}]^, Async.Spawn^) ?->{X, a} R): R =
    Scope.apply[{X, a}](body)

  /** Runs `body` in an inner scope and transfers its resources to the outer scope on success. If `body` throws, the
    * inner scope is released immediately. For acquiring several resources atomically.
    *
    * What the value is made of besides, from outside of `body`, may be said, and is worked out where it is not:
    * {{{
    * Scope.extend[{source}]:
    *   val reader = Scope.open(new Reader)
    *   Scope.open[{source}](new Decoded(source, reader)) // released before `reader`
    * }}}
    */
  def extend[X^](using Async^)[A](body: (inner: Of[{}]^) ?=> A^{inner, X})(using outer: Scope^): A^{outer, X} =
    val own = outer.nested[{}]()
    outer.opened[A, X](own.releasedIfFailing(body(using own)))(_ => own.close())

  /** As `extend`, where `body` names what `outer`'s releases may use, for what it opens to be told. */
  private[async] def extending[X^](using outer: Scope^, a: Async^)[A, B^](
      body: (inner: outer.Inner^) ?->{B} A^{inner, X}
  ): A^{outer, X} =
    val own = outer.inner()
    outer.opened[A, X](own.releasedIfFailing(body(using own)))(_ => own.close())

  /** As `extending`, of what uses something of a lender's: it lives in a future of `lender`, and so is closed, and
    * waited for, as the lender ends, before what it uses is freed, or as `outer` ends if that is first. Fails with an
    * `IOException` if the lender has ended.
    */
  private[async] def borrowing[X^](lender: CompletionGroup^)(using outer: Scope^, a: Async^)[A, B^](
      body: (inner: outer.Inner^, own: Async^) ?->{B} A^{inner, X}
  ): A^{outer, X} =
    if lender.isCancelled then throw new ClosedChannelException
    val (it, life) =
      // Unchecked: what it is made of is said in the result's type, and it is closed no later than `outer` is.
      try outer.innerLiving[A](lender)(unsafeAssumePure(body))
      catch case _: CancellationException if lender.isCancelled && !a.group.isCancelled => throw new ClosedChannelException
    outer.opened[A, X](it)(_ => end(life))

  /** Opens something in a scope that lives in a future of `group`, until that is cancelled. Gives it, and the future.
    * The body is run in the future, with the future's own `Async`.
    */
  private[streams] def living[X^, A](group: CompletionGroup^)(using a: Async^)[B^](
      body: (s: Of[X]^, own: Async^) ?->{B} A
  ): (A, Future[Unit]) =
    val opened = Future.Promise[A]()
    // Unchecked: only spawned with, which waits for nothing of the caller's.
    val spawn = unsafeAssumePure(Async.spawningIn(group))
    val life = Future {
      try
        run[X]:
          opened.complete(Success(body))
          try Future.Promise[Unit]().await
          catch case _: CancellationException => () // so that what closing it fails with is the future's failure
      catch
        case e: Throwable =>
          opened.complete(Failure(e)) // which does nothing if it was opened
          throw e
    }(using spawn, spawn)
    try (opened.await, life)
    catch
      case e: Throwable =>
        life.cancel()
        uninterruptible(life.awaitResult): Unit
        throw e

  /** Has what lives in `life` closed, and waits until it is. */
  private def end(life: Future[Unit])(using Async^): Unit =
    life.cancel()
    uninterruptible(life.awaitResult) match
      case Failure(e) if !e.isInstanceOf[CancellationException] => throw e
      case _                                                    => ()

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
    * It may be a capability, made here: `s`'s from then on, as anything else is. The type of a new one does not say
    * what it is made of, so `make` may use what is `s`'s, and `X`, and nothing else.
    */
  def bracket[X^](using s: Scope^)[A](make: s.Make[A, X])(close: s.Release[A, X])(using
      a: Async^
  ): A^{s, X} =
    s.opened[A, X](make(using a))(close)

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
    val group = bracket(CompletionGroup())(_.end())
    Async.spawningIn(group)

  /** Has `last` done when `s` ends, before what was opened earlier in it is released. For what must be done with what a
    * scope holds and opens nothing itself; it may use what `close` of `bracket` may.
    * {{{
    * Scope.defer(println("over"))
    * }}}
    */
  def defer(using s: Scope^)(last: s.Deferred)(using a: Async^): Unit =
    s.add(last)

  /** A resource that lives as long as the scope it is opened in: for a value with state that is to be released.
    * {{{
    * class Session(using Opening^) extends Resource:
    *   def send(text: String): Unit = ...
    *   def release()(using Ending^, Async^): Unit = ... // called when the scope ends
    *
    * def session()(using s: Scope^, a: Async^): Session^{s} = Scope.open(new Session)
    * }}}
    * It is made in `Scope.open` and nowhere else, as that takes an `Opening`, so there is none that is not released.
    * It is not released before the scope ends, as that takes an `Ending`. Both hold whether captures are checked or
    * not. Where they are, it does not escape the scope either.
    */
  abstract class Resource(using private[Scope] val opening: Opening^):
    if !opening.spend() then throw IllegalStateException("One resource is made in each Scope.open, and nowhere else")

    /** What a scope calls `release` with, and no one else can: only `Scope.open` has one made, for this resource alone,
      * once its turn has come. So it releases nothing early, and nothing else. Under capture checking it is lent for as
      * long as that takes. A `release` that still gets it out, as an `Any` to be cast back or in a future of a group
      * that outlives the call, could be called again with it: that is for whoever writes the `release` not to do, and
      * nothing checks it as the program runs.
      */
    final class Ending private[Scope] () extends caps.ExclusiveCapability

    /** Releases it. Called once, when the scope ends, after what was opened later has been released. */
    def release()(using Ending^, Async^): Unit

  /** What a [[Resource]] is made with: had only within `Scope.open`, which has what is made with it released, and
    * good for one. Under capture checking it does not leave there, and neither does what is made with it but as the
    * result.
    */
  final class Opening private[Scope] () extends caps.ExclusiveCapability:
    @untrackedCaptures private var spent = false

    /** Takes what it is good for, and whether there was any. */
    private[Scope] def spend(): Boolean = synchronized {
      val first = !spent
      spent = true
      first
    }

  /** Opens what `make` makes, which is released when `s` ends. What fails as it is made is not released, as there may
    * be only half of it. So what can fail once it is made is to come after it is opened, and then it is released at
    * once:
    * {{{
    * Scope.extend:
    *   val session = Scope.open(new Session)
    *   session.greet()
    *   session
    * }}}
    *
    * What it is made of besides, which nothing says lasts as long as `s`, is to be said: the result goes no further
    * than that does. But it is released when `s` ends, which may be after that has: say it only where its `release` can
    * do without it, or bears its having ended.
    * {{{
    * Scope.open[{connection}](new Framed(connection))
    * }}}
    * As with `bracket`, `make` may use what is `s`'s, and `X`, and nothing else.
    */
  def open[X^](using s: Scope^)[A <: Resource](make: s.MakeResource[A, X])(using
      a: Async^
  ): A^{s, X} =
    val opening = new Opening()
    s.opened[A, X] {
      val it =
        try make(using opening)
        finally opening.spend()
      if it.opening ne opening then throw IllegalStateException("Scope.open was given what it did not make")
      it
    }(it => it.release()(using new it.Ending()))
