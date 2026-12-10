package gears.async.streams

import gears.async.Async

import language.experimental.captureChecking

/** A stream that lends its elements: each is acquired for its turn, and released when what is downstream is done with
  * it. A stream of connections, each closed once it has been handled. It is what `Stream.resource` gives, and `scoped`,
  * of a stream of resources.
  *
  * An element is lent. To code that is capture checked, its type says which `Async` it came with (`R^{a}`), the one its
  * stage is performed on, and it cannot be returned, kept or closed over beyond that stage: what a stage makes of an
  * element is a value that needs nothing of it, and those are an ordinary `Stream`'s.
  *
  * The stages are the ordinary stream's, by which they are performed: a stage that works on an element in a future of
  * its own (`parEvalMap`) keeps what was acquired for the element until its work is done.
  */
final class ScopedStream[+R] private[streams] (elements: Stream[R]^):

  /** The elements as an ordinary stream's, which says nothing of their being lent: for the streams' own stages, which
    * keep to it themselves, and for the tests of what the stages keep.
    */
  private[streams] def unchecked: Stream[R]^{this} = elements

  /** What `f` makes of each element, for an `f` that only computes. */
  def map[B](f: (x: R^) => B): Stream[B]^{this, f} = unchecked.map(x => f(x))

  /** What `f` makes of each element, for an `f` that may suspend: performed on upstream's `Async`, one at a time. */
  def evalMap[B](f: (a: Async^) ?=> R^{a} ->{a, caps.any} B): Stream[B]^{this, f} = unchecked.evalMap(x => f(x))

  /** The elements `p` holds for: the others are released at once. */
  def filter(p: (x: R^) => Boolean): ScopedStream[R]^{this, p} = ScopedStream(unchecked.filter(x => p(x)))

  /** The elements of the stream `f` makes of each element, which may use the element: it is released when that stream
    * has ended.
    */
  def flatMap[B](f: (x: R^) => Stream[B]^{x}): Stream[B]^{this, f} = unchecked.flatMap(x => f(x))

  /** The elements of the streams `f` makes of up to `parallelism` elements at once, each run in its own future, as they
    * come: a connection's replies, of several connections at once. An element is released when its stream has ended.
    */
  def parFlatMap[B](parallelism: Int)(f: (x: R^) => Stream[B]^{x}): Stream[B]^{this, f} =
    elements.map(x => f(x)).parJoin(parallelism)

  /** `f` on up to `parallelism` elements at once, each in its own future, the results in the elements' order. An
    * element is released when `f` is done with it and its result has been taken.
    */
  def parEvalMap[B](parallelism: Int)(f: (a: Async^) ?=> R^{a} ->{a, caps.any} B): Stream[B]^{this, f} =
    unchecked.parEvalMap(parallelism)(x => f(x))

  /** `parEvalMap`, with the results in the order in which they complete. */
  def parEvalMapUnordered[B](parallelism: Int)(f: (a: Async^) ?=> R^{a} ->{a, caps.any} B): Stream[B]^{this, f} =
    unchecked.parEvalMapUnordered(parallelism)(x => f(x))

  /** `f` on each element, one at a time, on upstream's `Async`: emits nothing. */
  def evalSink(f: (a: Async^) ?=> R^{a} ->{a, caps.any} Unit): Stream[Nothing]^{this, f} = unchecked.evalSink(x => f(x))

  /** `f` on up to `parallelism` elements at once, each in its own future: emits nothing. */
  def parEvalSink(parallelism: Int)(f: (a: Async^) ?=> R^{a} ->{a, caps.any} Unit): Stream[Nothing]^{this, f} =
    unchecked.parEvalSink(parallelism)(x => f(x))
