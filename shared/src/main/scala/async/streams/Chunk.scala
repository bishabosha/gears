package gears.async.streams

import scala.reflect.ClassTag
import scala.reflect.classTag
import scala.collection.mutable.ArrayBuilder

sealed trait Chunk[+A]:
  final def toArray[A1 >: A: ClassTag]: Array[A1] = classTag[A1].runtimeClass match
    case java.lang.Byte.TYPE =>
      val buf = ArrayBuilder.ofByte()
      def loop(self: Chunk[A], rest: List[Chunk[A]]): Unit =
        self match
          case Chunk.Bytes(values) =>
            buf.addAll(values)
            rest match
              case h :: t => loop(h, t)
              case Nil => ()
          case Chunk.Conc(left, right) =>
            loop(left, right :: rest)
          case Chunk.Spec(values) =>
            var i = 0
            while i < values.length do
              buf.addOne(values(i).asInstanceOf[Byte])
              i += 1
            rest match
              case h :: t => loop(h, t)
              case Nil => ()
      loop(this, Nil)
      buf.result().asInstanceOf[Array[A1]]
    case _ =>
      val buf = Array.newBuilder[A1]
      def loop(self: Chunk[A], rest: List[Chunk[A]]): Unit =
        self match
          case Chunk.Bytes(values) =>
            var i = 0
            while i < values.length do
              buf += values(i)
              i += 1
            rest match
              case h :: t => loop(h, t)
              case Nil => ()
          case Chunk.Conc(left, right) =>
            loop(left, right :: rest)
          case Chunk.Spec(values) =>
            var i = 0
            while i < values.length do
              buf += values(i)
              i += 1
            rest match
              case h :: t => loop(h, t)
              case Nil => ()
      loop(this, Nil)
      buf.result()


  final def map[B: ClassTag](f: A => B): Chunk[B] = classTag[B].runtimeClass match
    case java.lang.Byte.TYPE =>
      val f0 = f.asInstanceOf[A => Byte]
      val buf = ArrayBuilder.ofByte()
      def loop(self: Chunk[A], rest: List[Chunk[A]]): Unit =
        self match
          case Chunk.Bytes(values) =>
            var i = 0
            while i < values.length do
              buf.addOne(f0(values(i)))
              i += 1
            rest match
              case h :: t => loop(h, t)
              case Nil => ()
          case Chunk.Conc(left, right) =>
            loop(left, right :: rest)
          case Chunk.Spec(values) =>
            var i = 0
            while i < values.length do
              buf.addOne(f0(values(i)))
              i += 1
            rest match
              case h :: t => loop(h, t)
              case Nil => ()
      loop(this, Nil)
      Chunk.Bytes(buf.result()).asInstanceOf[Chunk[B]]
    case _ =>
      val buf = Array.newBuilder[B]
      def loop(self: Chunk[A], rest: List[Chunk[A]]): Unit =
        self match
          case Chunk.Bytes(values) =>
            var i = 0
            while i < values.length do
              buf += f(values(i))
              i += 1
            rest match
              case h :: t => loop(h, t)
              case Nil => ()
          case Chunk.Conc(left, right) =>
            loop(left, right :: rest)
          case Chunk.Spec(values) =>
            var i = 0
            while i < values.length do
              buf += f(values(i))
              i += 1
            rest match
              case h :: t => loop(h, t)
              case Nil => ()
      loop(this, Nil)
      Chunk.Spec(buf.result()).asInstanceOf[Chunk[B]]
  final def ++[B >: A](that: Chunk[B]): Chunk[B] = Chunk.Conc(this, that)

object Chunk:
  final case class Conc[A](left: Chunk[A], right: Chunk[A]) extends Chunk[A]
  final case class Bytes(values: Array[Byte]) extends Chunk[Byte]
  final case class Spec[A: ClassTag](values: Array[A]) extends Chunk[A]
