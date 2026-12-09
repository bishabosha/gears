package gears.async.streams

import gears.async.Async
import gears.async.default.given

import java.util.concurrent.Flow
import scala.jdk.CollectionConverters.*

import org.reactivestreams.tck.TestEnvironment
import org.reactivestreams.tck.flow.FlowPublisherVerification
import org.reactivestreams.tck.flow.FlowSubscriberBlackboxVerification
import org.testng.TestListenerAdapter
import org.testng.TestNG

object Tck:
  /** Where the publishers under test run their streams: the suite's own, for as long as it runs. */
  @volatile var spawn: Async.Spawn | Null = null

class PublisherTck extends FlowPublisherVerification[Integer](new TestEnvironment(300)):
  def createFlowPublisher(elements: Long): Flow.Publisher[Integer] =
    Stream
      .withEmitter[Integer] { emit =>
        var i = 0L
        while i < elements do
          emit(Integer.valueOf((i % 1000).toInt))
          i += 1
      }
      .toPublisher(using Tck.spawn.nn)

  def createFailedFlowPublisher(): Flow.Publisher[Integer] =
    Stream.eval[Integer](throw IllegalStateException("failed")).toPublisher(using Tck.spawn.nn)

class SubscriberTck extends FlowSubscriberBlackboxVerification[Integer](new TestEnvironment(300)):
  def createFlowSubscriber(): Flow.Subscriber[Integer] = Inbox[Integer](16, _ => ())
  def createElement(element: Int): Integer = Integer.valueOf(element)

/** Reactive Streams' own verification of a publisher and of a subscriber, run as it is written, with TestNG. */
class StreamPublisherTck extends munit.FunSuite:
  override val munitTimeout = scala.concurrent.duration.Duration(5, "min")

  private def verify(suite: Class[?]): Unit =
    Async.blocking:
      Tck.spawn = summon[Async.Spawn]
      val listener = TestListenerAdapter()
      val testng = TestNG()
      testng.setUseDefaultListeners(false)
      testng.setTestClasses(Array(suite))
      testng.addListener(listener)
      testng.run()
      val failed = (listener.getFailedTests.asScala ++ listener.getConfigurationFailures.asScala).map: r =>
        s"${r.getName}: ${r.getThrowable}"
      println(
        s"TCK ${suite.getSimpleName}: ${listener.getPassedTests.size} passed, ${failed.size} failed, " +
          s"${listener.getSkippedTests.size} skipped: ${listener.getSkippedTests.asScala.map(_.getName).mkString(", ")}"
      )
      assert(failed.isEmpty, failed.mkString("\n"))
      assert(listener.getPassedTests.size > 10, listener.getPassedTests.size)

  test("a stream as a publisher is one, by Reactive Streams' verification")(verify(classOf[PublisherTck]))
  test("what subscribes for a stream is a subscriber, by Reactive Streams' verification")(
    verify(classOf[SubscriberTck])
  )
