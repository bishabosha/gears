import gears.async.Async
import gears.async.AsyncOperations
import gears.async.default.given
import gears.async.streams.Stream

import java.util.concurrent.Flow
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*

class StreamPublisherBehavior extends munit.FunSuite:
  private val numbers = (1 to 1000).toList

  extension [A](publisher: Flow.Publisher[A])
    private def asStream(buffer: Int): Stream[A] = Stream.fromPublisher(publisher, buffer)

  test("a stream as a publisher and back is the stream, whatever the buffer") {
    Async.fromSync:
      for buffer <- List(1, 16, 4096) do
        val there = Stream(numbers*).parEvalMap(8)(_ + 1).toPublisher.asStream(buffer).evalMap(_ * 2).runToList
        assertEquals(there, numbers.map(x => (x + 1) * 2))
  }

  test("a publisher is sent no more than it was asked for, and is stopped when the stream is") {
    Async.fromSync:
      val emitted = AtomicInteger()
      val endless = Stream(1).repeat.evalMap { x => emitted.incrementAndGet(); x }
      val taken = endless.toPublisher.asStream(16).take(10).runToList
      assertEquals(taken, List.fill(10)(1))
      AsyncOperations.sleep(50.millis)
      // Sixteen ahead of what the stream had taken, at most ten, and the one the stream had in hand when it was stopped.
      assert(emitted.get <= 10 + 16 + 1, emitted.get)
  }

  test("every element sent is either taken or dropped, once") {
    Async.fromSync:
      for _ <- 1 to 50 do
        val emitted = java.util.concurrent.ConcurrentLinkedQueue[Int]()
        val dropped = java.util.concurrent.ConcurrentLinkedQueue[Int]()
        val counter = AtomicInteger()
        val endless = Stream(1).repeat.evalMap(_ => counter.incrementAndGet())
        val publisher = endless.toPublisher
        // Counted where the subscriber is sent it, which is where an element becomes the stream's to take or drop.
        val counted = new Flow.Publisher[Int]:
          def subscribe(s: Flow.Subscriber[? >: Int]): Unit = publisher.subscribe(new Flow.Subscriber[Int]:
            def onSubscribe(sub: Flow.Subscription): Unit = s.onSubscribe(sub)
            def onNext(x: Int): Unit = { emitted.add(x); s.onNext(x) }
            def onError(e: Throwable): Unit = s.onError(e)
            def onComplete(): Unit = s.onComplete())
        val taken = Stream.fromPublisher(counted, 16, x => dropped.add(x).asInstanceOf[Unit]).take(10).runToList
        assertEquals(taken, (1 to 10).toList)
        AsyncOperations.sleep(5.millis)
        assertEquals(taken ++ dropped.toArray(Array[Integer]()).map(_.toInt).sorted, (1 to emitted.size).toList)
  }

  test("a failure of the stream is the publisher's, after what came before it") {
    Async.fromSync:
      val broken = new IllegalStateException("broken")
      val failing = Stream(numbers*).evalMap(x => if x == 500 then throw broken else x)
      val seen = AtomicInteger()
      val result =
        scala.util.Try(failing.toPublisher.asStream(4096).evalMap { x => seen.incrementAndGet(); x }.runToList)
      assertEquals(result, scala.util.Failure(broken))
      assertEquals(seen.get, 499)
  }

  test("a subscriber that asks for nothing, or less, is told so, and sent no more") {
    Async.fromSync:
      val failure = gears.async.Future.Promise[Throwable]()
      Stream(numbers*).toPublisher.subscribe(new Flow.Subscriber[Int]:
        def onSubscribe(s: Flow.Subscription): Unit = s.request(0)
        def onNext(x: Int): Unit = failure.complete(scala.util.Success(AssertionError(s"sent $x")))
        def onError(e: Throwable): Unit = failure.complete(scala.util.Success(e))
        def onComplete(): Unit = failure.complete(scala.util.Success(AssertionError("completed"))))
      val told = failure.await
      assert(told.isInstanceOf[IllegalArgumentException], told)
  }
