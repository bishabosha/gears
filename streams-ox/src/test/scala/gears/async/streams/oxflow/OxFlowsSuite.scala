package gears.async.streams.oxflow

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.default.given
import gears.async.streams.Stream

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*

import ox.flow.Flow

class OxFlowsSuite extends munit.FunSuite:

  private def list[A](stream: Stream[A])(using Async): List[A] =
    val out = List.newBuilder[A]
    stream.evalSink(x => out.synchronized(out += x)).foreachDrop
    out.result()

  private val numbers = (1 to 1000).toList

  test("a stream as a flow emits what the stream does, through stages of Ox's that fork") {
    val flow = Stream(numbers*).evalMap(x => x * 2).toFlow
    assertEquals(flow.runToList(), numbers.map(_ * 2))
    assertEquals(flow.buffer().map(_ + 1).runToList(), numbers.map(_ * 2 + 1))
    assertEquals(flow.mapPar(4)(_ + 1).runToList(), numbers.map(_ * 2 + 1))
  }

  test("a stream as a flow, whose stages suspend and run in futures of their own") {
    val stream = Stream(numbers*)
      .parEvalMap(8) { x =>
        if x % 100 == 0 then AsyncOperations.sleep(1.millis)
        x + 1
      }
    assertEquals(stream.toFlow.runToList(), numbers.map(_ + 1))
    assertEquals(stream.toFlow.buffer().mapPar(4)(_ * 2).runToList(), numbers.map(x => (x + 1) * 2))
  }

  test("a flow as a stream emits what the flow does, into stages that suspend and run in futures of their own") {
    Async.blocking:
      assertEquals(list(Flow.fromIterable(numbers).map(_ * 2).toStream), numbers.map(_ * 2))
      val suspended = Flow
        .fromIterable(numbers)
        .toStream
        .evalMap { x =>
          if x % 100 == 0 then AsyncOperations.sleep(1.millis)
          x + 1
        }
      assertEquals(list(suspended), numbers.map(_ + 1))
      val parallel = Flow.fromIterable(numbers).toStream.parEvalMap(8) { x =>
        if x % 100 == 0 then AsyncOperations.sleep(1.millis)
        x + 1
      }
      assertEquals(list(parallel), numbers.map(_ + 1))
  }

  test("a flow whose stages fork, as a stream whose stages suspend") {
    Async.blocking:
      val flow = Flow.fromIterable(numbers).buffer().mapPar(4)(_ * 2)
      val stream = flow.toStream.parEvalMap(8) { x =>
        if x % 100 == 0 then AsyncOperations.sleep(1.millis)
        x + 1
      }
      assertEquals(list(stream), numbers.map(_ * 2 + 1))
  }

  test("each takes only as much of the other as it asks for, and the other is stopped there") {
    val emitted = AtomicInteger()
    val endless = Stream(1).repeat.evalMap { x =>
      emitted.incrementAndGet()
      x
    }
    assertEquals(endless.toFlow.take(10).runToList(), List.fill(10)(1))
    assert(emitted.get <= 11, emitted.get)

    val produced = AtomicInteger()
    val forever = Flow.repeat(1).tap(_ => produced.incrementAndGet().asInstanceOf[Unit])
    Async.blocking:
      assertEquals(list(forever.toStream.take(10)), List.fill(10)(1))
    assert(produced.get <= 11, produced.get)
  }

  test("there and back again, each way") {
    Async.blocking:
      assertEquals(list(Stream(numbers*).toFlow.map(_ + 1).toStream.evalMap(_ * 2)), numbers.map(x => (x + 1) * 2))
    val back = Flow.fromIterable(numbers).toStream.evalMap(_ + 1).toFlow.map(_ * 2)
    assertEquals(back.runToList(), numbers.map(x => (x + 1) * 2))
  }

  test("a stream that emits from futures of its own, into a stage of Ox's that is entered from one thread") {
    val stream = Stream(numbers*).parEvalMap(8)(x => x + 1)
    assertEquals(stream.toFlow.mapPar(4)(_ * 2).runToList(), numbers.map(x => (x + 1) * 2))
    assertEquals(stream.toFlow.take(10).runToList(), numbers.take(10).map(_ + 1))
  }

  test("one that is interrupted or cancelled stops the other, which is gone before it goes on") {
    val released = AtomicInteger()
    val holding = gears.async.streams.Resource {
      gears.async.streams.Resource.onRelease(released.incrementAndGet())
      1
    }
    val held = Stream.withEmitter[Int] { emit =>
      holding.use(x => for y <- Stream(x).repeat.evalMap { x => AsyncOperations.sleep(1.millis); x } do emit(y))
    }
    val timed = ox.timeoutOption(100.millis)(held.toFlow(16).runDrain())
    assertEquals(timed, None)
    assertEquals(released.get, 1)

    val finished = AtomicInteger()
    val slow = Flow.repeat(1).tap(_ => ox.sleep(1.millis)).onComplete(finished.incrementAndGet().asInstanceOf[Unit])
    Async.blocking:
      val running = gears.async.Future(list(slow.toStream))
      AsyncOperations.sleep(100.millis)
      running.cancel()
      assert(running.awaitResult.isFailure)
    assertEquals(finished.get, 1)
  }

  for buffer <- List(1, 16, 4096) do
    test(s"with a buffer of $buffer, the same elements in the same order, each way") {
      val stream = Stream(numbers*).parEvalMap(8)(x => x + 1)
      assertEquals(stream.toFlow(buffer).mapPar(4)(_ * 2).runToList(), numbers.map(x => (x + 1) * 2))
      Async.blocking:
        val flow = Flow.fromIterable(numbers).buffer().mapPar(4)(_ * 2)
        assertEquals(list(flow.toStream(buffer).evalMap(_ + 1)), numbers.map(_ * 2 + 1))
        assertEquals(
          list(Stream(numbers*).toFlow(buffer).map(_ + 1).toStream(buffer).evalMap(_ * 2)),
          numbers.map(x => (x + 1) * 2)
        )
    }

  test("with a buffer, one runs ahead of the other by no more than it, and is stopped there") {
    val emitted = AtomicInteger()
    val endless = Stream(1).repeat.evalMap { x =>
      emitted.incrementAndGet()
      x
    }
    assertEquals(endless.toFlow(16).take(10).runToList(), List.fill(10)(1))
    // The ten taken, a buffer that was taken whole, one that filled behind it, and the element that found it full.
    assert(emitted.get <= 10 + 16 + 16 + 1, emitted.get)

    val produced = AtomicInteger()
    val forever = Flow.repeat(1).tap(_ => produced.incrementAndGet().asInstanceOf[Unit])
    Async.blocking:
      assertEquals(list(forever.toStream(16).take(10)), List.fill(10)(1))
    assert(produced.get <= 10 + 16 + 16 + 1, produced.get)
  }

  for buffer <- List(0, 16) do
    test(s"with a buffer of $buffer, every element emitted is either taken or dropped, once") {
      for _ <- 1 to 50 do
        val emitted = java.util.concurrent.ConcurrentLinkedQueue[Int]()
        val dropped = java.util.concurrent.ConcurrentLinkedQueue[Int]()
        val counter = AtomicInteger()
        val endless = Stream(1).repeat.evalMap { _ =>
          val x = counter.incrementAndGet()
          emitted.add(x)
          x
        }
        val taken = endless.toFlow(buffer, x => dropped.add(x).asInstanceOf[Unit]).take(10).runToList()
        assertEquals(taken, (1 to 10).toList)
        assertEquals(taken ++ dropped.toArray(Array[Integer]()).map(_.toInt).sorted, (1 to emitted.size).toList)

        val produced = java.util.concurrent.ConcurrentLinkedQueue[Int]()
        val refused = java.util.concurrent.ConcurrentLinkedQueue[Int]()
        val forever = Flow.iterate(1)(_ + 1).tap(x => produced.add(x).asInstanceOf[Unit])
        val took = Async.blocking(list(forever.toStream(buffer, x => refused.add(x).asInstanceOf[Unit]).take(10)))
        assertEquals(took, (1 to 10).toList)
        assertEquals(took ++ refused.toArray(Array[Integer]()).map(_.toInt).sorted, (1 to produced.size).toList)
    }

  for buffer <- List(0, 16) do
    test(s"with a buffer of $buffer, elements that own something are the flow's to use, and the rest are closed") {
      import gears.async.streams.{Owned, Resource}
      val open = java.util.concurrent.ConcurrentHashMap.newKeySet[Int]()
      val early = AtomicInteger()
      def used(owned: Owned[Int]): Int = Async.blocking:
        owned.use { i =>
          Thread.`yield`()
          if !open.contains(i) then early.incrementAndGet()
          i
        }
      // As a server's connections are: each open from when it is emitted, closed by its use, and those never used
      // closed with the block they were made in, which outlasts the stream.
      def running(taken: Int) = Resource:
        val home = summon[Resource.Owner]
        val stream = Stream.withEmitter[Owned[Int]] { emit =>
          for i <- numbers.take(200) do
            open.add(i)
            emit(Owned(Resource.bracket(i)(_ => open.remove(i)))(open.remove(i))(using home))
        }
        assertEquals(stream.toFlow(buffer).take(taken).map(used).runToList(), numbers.take(taken))
        open.size
      Async.blocking:
        assertEquals(running(200).use(left => left), 0)
        assertEquals(early.get, 0)
        // Those the flow did not take are closed with the block.
        running(10).use(left => left)
        assertEquals(early.get, 0)
        assert(open.isEmpty, open)
    }

  test("with a buffer, an element does not wait for others to fill it") {
    // Each element is emitted only once the one before has come out of the other side.
    val seen = java.util.concurrent.Semaphore(1)
    val stepped = Stream(numbers.take(50)*).evalMap { x =>
      seen.acquire()
      x
    }
    assertEquals(stepped.toFlow(4096).tap(_ => seen.release()).runToList(), numbers.take(50))

    val taken = java.util.concurrent.Semaphore(1)
    val stepping = Flow.fromIterable(numbers.take(50)).tap(_ => taken.acquire())
    Async.blocking:
      assertEquals(list(stepping.toStream(4096).evalMap { x => taken.release(); x }), numbers.take(50))
  }

  test("with a buffer, what was emitted before a failure comes before it") {
    val broken = new IllegalStateException("broken")
    val seen = AtomicInteger()
    val failing = Stream(numbers*).evalMap(x => if x == 500 then throw broken else x)
    assertEquals(
      intercept[IllegalStateException](
        failing.toFlow(4096).tap(_ => seen.incrementAndGet().asInstanceOf[Unit]).runDrain()
      ),
      broken
    )
    assertEquals(seen.get, 499)

    val took = AtomicInteger()
    val flow = Flow.fromIterable(numbers).map(x => if x == 500 then throw broken else x)
    Async.blocking:
      assertEquals(
        intercept[IllegalStateException](list(flow.toStream(4096).evalMap { x => took.incrementAndGet(); x })),
        broken
      )
    assertEquals(took.get, 499)
  }

  test("a failure of one is the failure of the other") {
    val broken = new IllegalStateException("broken")
    val failing = Stream(numbers*).evalMap(x => if x == 500 then throw broken else x)
    assertEquals(intercept[IllegalStateException](failing.toFlow.runDrain()), broken)
    // Across a stage of Ox's that forks it is as Ox has it: the failure of a channel, of which this is the cause.
    val closed = intercept[ox.channels.ChannelClosedException.Error](failing.toFlow.buffer().runDrain())
    assertEquals(closed.getCause, broken)

    val flow = Flow.fromIterable(numbers).map(x => if x == 500 then throw broken else x)
    Async.blocking:
      assertEquals(intercept[IllegalStateException](list(flow.toStream)), broken)
      // And what a stage downstream throws ends the flow with it.
      assertEquals(
        intercept[IllegalStateException](list(Flow.fromIterable(numbers).toStream.evalMap(_ => throw broken))),
        broken
      )
  }
