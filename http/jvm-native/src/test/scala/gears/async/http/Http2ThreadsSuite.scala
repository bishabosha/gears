package gears.async.http

import gears.async.Async
import gears.async.Future
import gears.async.default.given
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.net.Connection

import java.util.ArrayDeque
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*

/** What an HTTP/2 connection's streams share, where they are different threads': on Node.js there is only one. */
class Http2ThreadsSuite extends IoSuite:

  /** A connection whose peer says each of `says`, and nothing more. */
  private final class Scripted(says: Array[Byte]*) extends Connection:
    private var left = says.toList
    private val never = Future.Promise[Unit]()
    def readOrNull()(using Async): Chunk[Byte] | Null = left match
      case Nil          => never.asFuture.await; null
      case next :: rest =>
        left = rest
        ByteChunk.wrap(next)
    def write(bytes: Chunk[Byte])(using Async): Unit = ()
    def endOfOutput()(using Async): Unit = ()
    def abandon(): Unit = ()
    def reset(): Unit = ()
    def localAddress: IpSocketAddress = IpSocketAddress(IpAddress.IPv4Loopback, 0)
    def peerAddress: IpSocketAddress = IpSocketAddress(IpAddress.IPv4Loopback, 0)
    def readWithin(limit: FiniteDuration | Null): Unit = ()
    def readUntil(nanoTime: Long): Unit = ()
    def writeWithin(limit: FiniteDuration | Null): Unit = ()

  private def frame(kind: Int, flags: Int, stream: Int, payload: Int*): Array[Byte] =
    (Seq(0, payload.size >>> 8, payload.size, kind, flags, 0, 0, 0, stream) ++ payload).map(_.toByte).toArray

  /** What is kept of a body, which counts how often it is used, and how often by one who has not the lock. */
  private final class Watched(locked: () => Boolean) extends ArrayDeque[Chunk[Byte]]:
    val uses = AtomicInteger()
    val unlocked = AtomicInteger()
    private def used(): Unit =
      uses.incrementAndGet()
      if !locked() then unlocked.incrementAndGet()
    override def isEmpty(): Boolean = { used(); super.isEmpty() }
    override def addLast(bytes: Chunk[Byte]): Unit = { used(); super.addLast(bytes) }
    override def addFirst(bytes: Chunk[Byte]): Unit = { used(); super.addFirst(bytes) }
    override def pollFirst(): Chunk[Byte] = { used(); super.pollFirst() }
    override def clear(): Unit = { used(); super.clear() }

  test("what is kept of a body is added to and taken from under the connection's lock") {
    Io.run(using backend):
      val connection = new Scripted(
        frame(4, 0, 0) ++ frame(1, 4, 1, 0x88),
        frame(0, 0, 1, 1, 2),
        frame(0, 0, 1, 3) ++ frame(0, 1, 1, 4)
      )
      var http2: Http2 | Null = null
      val kept = new Watched(() => Thread.holdsLock(http2.nn))
      http2 = new Http2(connection, client = true, Chunk.empty, 64 * 1024, () => kept)
      val answer = http2.nn.exchange(HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty))
      val body = Http1.all(answer.body)
      http2.nn.done(answer)
      assertEquals(body.toSeq, Seq[Byte](1, 2, 3, 4))
      assert(kept.uses.get > 0, "the body was not kept where this looks")
      assertEquals(kept.unlocked.get, 0)
  }
