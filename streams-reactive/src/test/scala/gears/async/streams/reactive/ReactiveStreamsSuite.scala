package gears.async.streams.reactive

import gears.async.Async
import gears.async.default.given
import gears.async.streams.Stream

import org.reactivestreams.Publisher
import org.reactivestreams.Subscriber
import org.reactivestreams.Subscription

class ReactiveStreamsSuite extends munit.FunSuite:
  private val numbers = (1 to 1000).toList

  test("a stream as a publisher and back is the stream") {
    Async.blocking:
      val publisher: Publisher[Int] = Stream(numbers*).parEvalMap(8)(_ + 1).toReactivePublisher
      assertEquals(publisher.toStream(16).evalMap(_ * 2).runToList, numbers.map(x => (x + 1) * 2))
  }

  test("a publisher that is not gears', as a stream: asked for no more than the buffer, and cancelled when stopped") {
    @volatile var asked = 0L
    @volatile var sent = 0
    @volatile var cancelled = false
    // Sends what it is asked for, from the thread that asks.
    val counting = new Publisher[Int]:
      def subscribe(s: Subscriber[? >: Int]): Unit = s.onSubscribe(new Subscription:
        def request(n: Long): Unit =
          asked += n
          var i = 0L
          while i < n && !cancelled do
            sent += 1
            s.onNext(sent)
            i += 1
        def cancel(): Unit = cancelled = true)
    Async.blocking:
      assertEquals(counting.toStream(16).take(40).runToList, (1 to 40).toList)
    assert(cancelled)
    assert(sent <= 40 + 16, sent)
    assert(asked <= 40 + 16, asked)
  }
