package gears.async.tls

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.Future
import gears.async.io.Io
import gears.async.io.testkit.BufferArena
import gears.async.io.testkit.MarkedBuffers
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.net.Connection

import java.io.IOException
import java.nio.channels.ClosedChannelException

import TlsFixtures.*

/** Connections that go on after the client or the server that secured them, where those have an engine for each, over
  * buffers and a context that are freed with them.
  */
class EndedPoolSuite extends OverBackend with TlsTestSupport:

  test("a secured connection that outlives its server uses nothing that was the server's") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope:
        val marked = new MarkedBuffers(BufferArena.open().allocate)
        val client = Tls.client(trusting)
        Scope { (outer: Scope, _: Async.Spawn) ?=>
          val (there, here) = Scope:
            val server = Tls.server(localhost)(using summon, marked)
            val there = Future(client.secure(near, "localhost")(using outer))
            val here = server.secure(far)(using outer)
            (there.await, here)
          val sent = far.written
          intercept[IOException](here.write(Bytes.wrap(Array(1.toByte))))
          there.write(Bytes.wrap(Array(2.toByte)))
          intercept[IOException](here.readOrNull())
          assertEquals(far.written, sent)
          assertEquals(marked.writtenSince, 0)
        }
        // Nor was it as the connection was released.
        assertEquals(marked.writtenSince, 0)
  }

  /** `under`, whose next write waits once `hold` is called, until `gate` is complete. */
  private final class Stuck(under: Connection) extends Connection:
    @volatile private var holding = false
    val asked = Future.Promise[Unit]() // that it was read from
    val reached = Future.Promise[Unit]()
    val gate = Future.Promise[Unit]()
    def hold(): Unit = holding = true
    def readOrNull()(using Async): Bytes | Null =
      asked.complete(scala.util.Success(()))
      under.readOrNull()
    def write(bytes: Bytes)(using Async): Unit =
      if holding then
        holding = false
        reached.complete(scala.util.Success(()))
        gate.asFuture.await
      under.write(bytes)
    def endOfOutput()(using Async): Unit = under.endOfOutput()
    def abandon(): Unit = under.abandon()
    def reset(): Unit = under.reset()
    def localAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = under.localAddress
    def peerAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = under.peerAddress
    def readWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = ()
    def readUntil(nanoTime: Long): Unit = ()
    def writeWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = ()

  test("a handshake under way as its server ends fails, also while the server waits for another connection's write") {
    Io.run(using backend):
      val (near, far) = pair()
      val (nearLater, farLater) = pair()
      Scope:
        val first = Tls.client(trusting)
        val second = Tls.client(trustingAnother.protocols("h2"))
        Scope { (outer: Scope, late: Async.Spawn) ?=>
          val stuck = new Stuck(far)
          val begun = Future.Promise[Future[SecureConnection]]()
          val serving = Future:
            Scope:
              val server = Tls.server(localhostAndOther.protocols("h2"))
              val there = Future(first.secure(near, "localhost")(using outer))
              val here = server.secure(stuck)(using outer)
              there.await
              stuck.hold()
              Future(here.write(Bytes.wrap(Array(1.toByte))))(using late, late)
              stuck.reached.asFuture.await
              // One that is still to hear from its client, as the scope ends.
              val later = new Stuck(farLater)
              val shaking = Future(server.secure(later)(using outer))(using late, late)
              later.asked.asFuture.await
              begun.complete(scala.util.Success(shaking))
          try
            val shaking = begun.asFuture.await
            summon[AsyncOperations].sleep(100) // by when the scope is ending, and waits for the write
            val asking = Future(second.secure(nearLater, "other.test"))
            // Without a call to its engine, whose context is about to be freed.
            val shaken = shaking.awaitResult
            assert(shaken.failed.toOption.exists(_.isInstanceOf[ClosedChannelException]), shaken.toString)
            // The server is there still, for the write.
            val ended = serving.poll()
            assert(ended.isEmpty, "the server did not wait")
            asking.cancel() // it hears nothing over this connection
          finally stuck.gate.complete(scala.util.Success(()))
          serving.awaitResult: Unit
        }
  }
