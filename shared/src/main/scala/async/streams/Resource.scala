package gears.async.streams

import gears.async.Async

trait Resource[+A]:
  class Handle[+R](private[streams] val value: R)(private[streams] val release: () => Async ?=> Unit)

  private[streams] def acquire()(using Async): Handle[A]

  def use[R](f: A => R)(using Async): R =
    val h = acquire()
    try f(h.value)
    finally h.release()

  final def map[B](f: A => B): Resource[B] =
    new Resource[B]:
      private[streams] def acquire()(using Async): Handle[B] =
        val up = Resource.this.acquire()
        Handle(f(up.value))(() => up.release())

  final def flatMap[B](f: A => Resource[B]): Resource[B] =
    new Resource[B]:
      private[streams] def acquire()(using Async): Handle[B] =
        val up = Resource.this.acquire()
        val down = f(up.value).acquire()
        Handle(down.value)(() => { down.release(); up.release() })


object Resource:

  def of[A](a: A)(close: A => Async ?=> Unit): Resource[A] =
    new Resource[A]:
      val elem = a
      private[streams] def acquire()(using Async): Handle[A] = Handle(elem)(() => close(elem))

  def bracket[A](make: Async ?=> A)(close: A => Async ?=> Unit): Resource[A] =
    new Resource[A]:
      private[streams] def acquire()(using Async): Handle[A] =
        val a = make
        Handle(a)(() => close(a))
