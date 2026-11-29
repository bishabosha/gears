package gears.async.streams

import gears.async.Async
import gears.async.uninterruptible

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
  */
trait Resource[+A]:

  /** Acquires the resource: its value, and what releases it. */
  private[streams] def open()(using Async): Resource.Handle[A]

  /** Acquires the resource for `f`, and releases it when `f` is done, however it ends. If `f` fails, its failure is the
    * one thrown, with the release's in it if that failed too.
    */
  final def use[R](f: A => R)(using Async): R =
    val handle = open()
    val result =
      try f(handle.value)
      catch
        case e: Throwable =>
          try handle.release()
          catch case released: Throwable => if released ne e then e.addSuppressed(released)
          throw e
    handle.release()
    result

  /** Within a `Resource` block: acquires the resource for the block's own, which releases it when it is released, after
    * everything the block acquired later.
    */
  final def acquire()(using owner: Resource.Owner, async: Async): A =
    val handle = open()
    owner.add(handle.release)
    handle.value

object Resource:

  private[streams] final class Handle[+A](val value: A, val release: () => Async ?=> Unit)

  /** What a `Resource` block has acquired so far: there for the block's `acquire`s and `onRelease`s, implicitly. */
  final class Owner private[streams] ():
    private var releases: List[() => Async ?=> Unit] = Nil // the last acquired first

    private[streams] def add(release: () => Async ?=> Unit): Unit = releases = release :: releases

    /** Releases all of it, the last acquired first, each whatever the others did: the first failure is thrown once all
      * have been tried, with the others suppressed in it.
      */
    private[streams] def releaseAll()(using Async): Unit =
      var failure: Throwable | Null = null
      while releases.nonEmpty do
        val release = releases.head
        releases = releases.tail
        try release()
        catch
          case e: Throwable =>
            if failure == null then failure = e else failure.addSuppressed(e)
      if failure != null then throw failure

  /** The resource `body` makes: what it returns, of what it acquired on the way (`acquire`, `onRelease`). `body` is run
    * each time the resource is acquired.
    */
  def apply[A](body: (Owner, Async) ?=> A): Resource[A] = new Resource[A]:
    private[streams] def open()(using Async): Handle[A] =
      val owner = new Owner
      val value =
        try body(using owner)
        catch
          case e: Throwable =>
            try uninterruptible(owner.releaseAll())
            catch case released: Throwable => if released ne e then e.addSuppressed(released)
            throw e
      // A release is not cut short: if its acquirer has been cancelled, as a server being stopped is, what it does
      // that waits, a graceful close, is still done, and the cancellation is thrown once it has been.
      Handle(value, () => uninterruptible(owner.releaseAll()))

  /** Within a `Resource` block: performs `release` when the block's resource is released, after everything the block
    * acquired later.
    */
  def onRelease(release: Async ?=> Unit)(using owner: Owner): Unit = owner.add(() => release)

  /** The resource of what `make` makes, released by `close`. */
  def bracket[A](make: Async ?=> A)(close: A => Async ?=> Unit): Resource[A] = Resource:
    val a = make
    onRelease(close(a))
    a

  /** The resource of `a`, which there is already, released by `close`. */
  def of[A](a: A)(close: A => Async ?=> Unit): Resource[A] = Resource:
    onRelease(close(a))
    a
