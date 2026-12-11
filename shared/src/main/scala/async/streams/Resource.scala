package gears.async.streams

import gears.async.Async
import gears.async.uninterruptible

import language.experimental.captureChecking
import caps.unsafe.unsafeAssumePure

/** Something that is acquired, used and released: a socket, a pool, a server made of both.
  *
  * A resource is made of others in a block, in direct style:
  * {{{
  * val server: Resource[Server] = Resource:
  *   val pool = pools.acquire()
  *   val listener = listening(address).acquire()
  *   Server(pool, listener)
  * }}}
  * What the block acquires is released with the block's resource, the last acquired first, and each of them whatever
  * became of the others. If the block fails, what it had acquired by then is released before its failure is thrown.
  *
  * A release runs to its end even if whoever releases has been cancelled.
  *
  * This file is capture checked. To code that is too, what is acquired is lent: its type says which owner it was
  * acquired for (`A^{o}`), and it cannot be returned, kept or closed over beyond the block that owner is of.
  */
trait Resource[+A]:

  /** Acquires the resource for `owner`, which releases it. */
  protected def make()(using o: Resource.Owner^, a: Async^): A^{o}

  /** Acquires the resource for `f`, and releases it when `f` is done, however it ends. If `f` fails, its failure is the
    * one thrown, with the release's in it if that failed too.
    */
  final def use[R](f: (x: A^) => R)(using async: Async^): R =
    val owner = Resource.Owner()
    val result =
      try f(make()(using owner))
      catch
        case e: Throwable =>
          try owner.releases.close()
          catch case released: Throwable => if released ne e then e.addSuppressed(released)
          throw e
    owner.releases.close()
    result

  /** The stream `f` makes of the resource, which each run of it acquires, and releases when the run is over: the stream
    * of what a file reads, of a connection's work. Only what that stream emits comes out of it.
    */
  final def stream[B](f: (x: A^) => Stream[B]^{x}): Stream[B]^{this, f} =
    Stream.withEmitter[B](emit => use(x => f(x).foreach(y => emit(y))))

  /** Within a `Resource` block: acquires the resource for the block's own, which releases it when it is released, after
    * everything the block acquired later.
    */
  final def acquire()(using o: Resource.Owner^, a: Async^): A^{o} = make()

object Resource:

  /** What a `Resource` block has acquired so far, which is released with the block's resource: there for the block's
    * `acquire`s and `onRelease`s, implicitly. What is acquired for one that has been released already throws.
    */
  final class Owner private[streams] ():
    private[streams] val releases = Releases()

  /** The resource `body` makes: what it returns, of what it acquired on the way (`acquire`, `onRelease`). `body` is run
    * each time the resource is acquired.
    */
  def apply[A](body: (o: Owner^, a: Async^) ?=> A^{o}): Resource[A]^{body} = new Resource[A]:
    protected def make()(using outer: Owner^, async: Async^): A^{outer} =
      // The block has an owner of its own, released with its acquirer's: if it fails, what it had acquired by then is
      // released at once, and not kept until its acquirer is done.
      val own = Owner()
      // Trusted: the value is the block's own owner's, which lasts as long as its acquirer's does.
      val value: A =
        try unsafeAssumePure(body(using own, async))
        catch
          case e: Throwable =>
            try own.releases.close()
            catch case released: Throwable => if released ne e then e.addSuppressed(released)
            throw e
      outer.releases.add(() => own.releases.close())
      value

  /** Within a `Resource` block: performs `release` when the block's resource is released, after everything the block
    * acquired later.
    */
  def onRelease(release: Async^ ?=> Unit)(using owner: Owner^): Unit =
    owner.releases.add(
      unsafeAssumePure(() => (releasing: Async) ?=> release(using releasing))
    ) // trusted: kept until released

  /** The resource of what `make` makes, released by `close`. */
  def bracket[A](make: Async^ ?=> A^)(close: (a: Async^) ?=> A^{a} ->{a, caps.any} Unit): Resource[A]^{make, close} =
    Resource:
      val a: A = unsafeAssumePure(make) // trusted: the block's own from here on
      onRelease(close(a))
      a

/** Something that is its holder's to use, once: a connection a server has accepted, or what is made over one. `use`
  * gives it to a block and closes it when the block is done. A second `use` throws.
  *
  * One is made of something open already (`Owned.opened`), for an owner: if it is never used it is closed with that
  * owner, a server's when the server is closed, so none is left open, and a `use` after that throws. Or it is made of
  * others, in a block, in direct style, as a `Resource` is:
  * {{{
  * def secure(accepted: Owned[Connection]): Owned[SecureConnection] = Owned:
  *   handshake(accepted.acquire())
  * }}}
  * The block is run when that is used, and not before: until then what it would take is still its owner's, and closed
  * with it. What the block acquires is closed when the use is done, the last acquired first.
  */
final class Owned[+A] private (resource: Resource[A]^, take: () -> Boolean):

  /** Has `f` use it, and closes it when `f` is done, however it ends. */
  def use[R](f: (x: A^) => R)(using Async^): R =
    if !take() then throw IllegalStateException("Used already, or closed with the block it was made in")
    resource.use(f)

  /** The stream `f` makes of it, which is run once: the run uses it, and closes it when the run is over. */
  def stream[B](f: (x: A^) => Stream[B]^{x}): Stream[B]^{this, f} =
    Stream.withEmitter[B](emit => use(x => f(x).foreach(y => emit(y))))

  /** Within a block, an `Owned` one or a `Resource` one: takes it for the block's own, which closes it when it is
    * released. As a `use`, it is done once.
    */
  def acquire()(using o: Resource.Owner^, a: Async^): A^{o} =
    if !take() then throw IllegalStateException("Used already, or closed with the block it was made in")
    resource.acquire()

object Owned:

  /** What `body` makes, of what it acquired on the way, to be used once: `body` is run by that use. */
  def apply[A](body: (o: Resource.Owner^, a: Async^) ?=> A^{o}): Owned[A]^{body} =
    val used = java.util.concurrent.atomic.AtomicBoolean(false)
    new Owned(Resource(body), () => used.compareAndSet(false, true))

  /** `value`, which is open already: `close` closes it after its use, and `unused` if it never is used, when `owner` is
    * released. One of the two is done, once.
    */
  def opened[A](value: A^)(close: Async^ ?=> Unit)(unused: Async^ ?=> Unit)(using owner: Resource.Owner^): Owned[A] =
    // Trusted: all three are kept for as long as the owner lasts, and a use after that throws.
    val entry = owner.releases.add(unsafeAssumePure(() => (closing: Async) ?=> unused(using closing)))
    val closes = unsafeAssumePure(() => (closing: Async) ?=> close(using closing))
    val held: A = unsafeAssumePure(value)
    val resource: Resource[A] = Resource:
      summon[Resource.Owner].releases.add(closes)
      held
    new Owned(resource, () => entry.take())
