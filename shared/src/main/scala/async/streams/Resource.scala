package gears.async.streams

import gears.async.Async
import gears.async.Region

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
  * This file is capture checked. To code that is too, what is acquired is lent: its type says which `Async` it was
  * acquired with (`A^{a}`), and it cannot be returned, kept or closed over beyond the block that `Async` was lent to.
  */
trait Resource[+A]:

  /** Acquires the resource with `async`, which is to be one a block was lent (`use`, a `Resource` block): the value is
    * that block's, released when it is done.
    */
  protected def make()(using a: Async^): A^{a}

  /** Acquires the resource for `f`, and releases it when `f` is done, however it ends. If `f` fails, its failure is the
    * one thrown, with the release's in it if that failed too.
    */
  final def use[R](f: (x: A^) => R)(using async: Async^): R =
    val region = Region()
    val lent: Async^ = async.withRegion(region)
    val result =
      try f(make()(using lent))
      catch
        case e: Throwable =>
          try region.close()
          catch case released: Throwable => if released ne e then e.addSuppressed(released)
          throw e
    region.close()
    result

  /** Acquires the resource for the block this is called in, a `Resource` block or the `use` of one: it is released when
    * that is done, after everything acquired there later. Outside any of them there is nothing to release it, and this
    * throws.
    */
  final def acquire()(using a: Async^): A^{a} =
    if a.region == null then
      throw IllegalStateException(
        "A resource is acquired within a block that releases it: `use`, or a `Resource` block"
      )
    make()

object Resource:

  /** The resource `body` makes: what it returns, of what it acquired on the way (`acquire`, `onRelease`). `body` is run
    * each time the resource is acquired.
    */
  def apply[A](body: (a: Async^) ?=> A^{a}): Resource[A]^{body} = new Resource[A]:
    protected def make()(using async: Async^): A^{async} =
      // The block has a region of its own, released with its acquirer's: if it fails, what it had acquired by then is
      // released at once, and not kept until its acquirer is done.
      val outer = async.region.nn
      val own = Region()
      // Trusted: the value is the block's own region's, which lasts as long as its acquirer's does.
      val value: A =
        try unsafeAssumePure(body(using async.withRegion(own)))
        catch
          case e: Throwable =>
            try own.close()
            catch case released: Throwable => if released ne e then e.addSuppressed(released)
            throw e
      outer.add(() => own.close())
      value

  /** Within a block that releases (`Resource`, `use`): performs `release` when the block's resource is released, after
    * everything the block acquired later.
    */
  def onRelease(release: Async^ ?=> Unit)(using async: Async^): Unit =
    val region = async.region
    if region == null then
      throw IllegalStateException("A release is added within a block that releases: `use`, or a `Resource` block")
    region.add(unsafeAssumePure(() => (releasing: Async) ?=> release(using releasing))) // trusted: kept until released

  /** The resource of what `make` makes, released by `close`. */
  def bracket[A](make: Async^ ?=> A^)(close: (a: Async^) ?=> A^{a} ->{a, caps.any} Unit): Resource[A]^{make, close} =
    Resource:
      val a: A = unsafeAssumePure(make) // trusted: the block's own from here on
      onRelease(close(a))
      a

/** Something that is open already and is its holder's to use, once: a connection a server has accepted. `use` gives it
  * to a block and closes it when the block is done. One that is never used is closed when the block it was made in is
  * done, a server's when the server is closed, so none is left open.
  *
  * A second `use` throws, and so does one after that block is done: there is nothing open to use by then.
  */
final class Owned[+A] private (resource: Resource[A], entry: Region.Entry):

  /** Has `f` use it, and closes it when `f` is done, however it ends. */
  def use[R](f: (x: A^) => R)(using Async^): R =
    if !entry.take() then throw IllegalStateException("Used already, or closed with the block it was made in")
    resource.use(f)

  /** Closes it unused. Nothing is done to one that was used, or closed, already. */
  def discard()(using async: Async^): Unit =
    if entry.take() then gears.async.uninterruptible(entry.release())(using async)

object Owned:

  /** What `resource` acquires of something open already, which `unused` closes if that is never done: when the block
    * this is called in is done, a `Resource` block, or at `discard`. Outside such a block this throws.
    */
  def apply[A](resource: Resource[A]^)(unused: Async^ ?=> Unit)(using async: Async^): Owned[A] =
    val region = async.region
    if region == null then
      throw IllegalStateException("Made within a block that releases it if it is never used: a `Resource` block")
    // Trusted: both are kept for as long as the region lasts, and a use after that throws.
    new Owned(
      unsafeAssumePure(resource),
      region.add(unsafeAssumePure(() => (closing: Async) ?=> unused(using closing)))
    )
