package gears.async.streams

import gears.async.Async

trait Resource[A]:
  def elem: A

  final def use[R](f: A => R)(using Async): R =
    try f(elem)
    finally release()

  protected def release()(using Async): Unit

  def loan[B](f: A => B): Resource[B] =
    new Resource[B]:
      val elem = f(Resource.this.elem)
      protected def release()(using Async): Unit =
        Resource.this.release()


object Resource:
  // class Scope[A](resource: Resource[A]):
  //   def open(using Async): Handle =
  //     val (a, release) = resource.acquire()
  //     new Handle(release)

  class Scope

  def scope[R](f: Scope => R): R = f(new Scope)

  def of[A](a: A)(close: A => Async ?=> Unit)(using Async): Resource[A] =
    new Resource[A]:
      val elem = a
      protected def release()(using Async): Unit =
        close(elem)

  def acquire[A](make: => A)(close: A => Async ?=> Unit)(using Async): Resource[A] =
    new Resource[A]:
      val elem = make
      protected def release()(using Async): Unit =
        close(elem)
