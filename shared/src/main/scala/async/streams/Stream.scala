package gears.async.streams

import gears.async.Async
import gears.async.Future
import gears.async.Channel
import gears.async.ReadableChannel
import gears.async.SendableChannel

sealed trait Stream[+A]:
  def parEvalMap(parallelism: Int)[B](f: A => Async ?=> B): Stream[B]
  def map[B](f: A => B): Stream[B]
  def flatMap[B](f: A => Stream[B]): Stream[B]

  def runDrain(using Async): Unit = ???
  def runToChannel(using Async): ReadableChannel[A] = ???
  def runToList(using Async): List[A] = ???

object Stream:

  def resource[A](r: Resource[A]): Stream[A] = ???


  def withEmitter[A](emitter: SendableChannel[A] => Async ?=> Unit): Stream[A] = ???

  // def resource[A](r: Resource[A]): Stream[A] = ???

  def fromChannel[A](ch: Channel[A]): Stream[A] = ???
