package gears.async.streams.reactive

import gears.async.Async
import gears.async.streams.Stream

import org.reactivestreams.FlowAdapters
import org.reactivestreams.Publisher

/** Gears' streams as publishers of Reactive Streams' own interfaces (`org.reactivestreams`), and those as streams. They
  * are the JDK's `java.util.concurrent.Flow` under another name, so this is `Stream.toPublisher` and
  * `Stream.fromPublisher` through the adapters Reactive Streams provides between the two: what is said there holds
  * here.
  */
extension [A](stream: Stream[A])

  /** This stream as a publisher of Reactive Streams': see `Stream.toPublisher`. */
  def toReactivePublisher(using Async.Spawn): Publisher[A] = FlowAdapters.toPublisher(stream.toPublisher[A])

extension [A](publisher: Publisher[A])

  /** This publisher as a stream: see `Stream.fromPublisher`. */
  def toStream(buffer: Int = 64, dropped: A => Unit = (_: A) => ()): Stream[A] =
    Stream.fromPublisher(FlowAdapters.toFlowPublisher(publisher), buffer, dropped)
