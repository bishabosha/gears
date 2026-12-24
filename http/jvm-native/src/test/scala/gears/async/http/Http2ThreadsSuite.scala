package gears.async.http

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.Future
import gears.async.default.given
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.net.Connection

import java.io.ByteArrayOutputStream
import scala.concurrent.duration.*
import scala.util.Success
import scala.util.Try

/** What an HTTP/2 connection's streams share, where they are different threads': on Node.js there is only one. */
class Http2ThreadsSuite extends IoSuite:

  /** A connection whose peer says what `says` gives, and nothing more once that is `null`. */
  private final class Scripted(says: Async ?=> Chunk[Byte] | Null) extends Connection:
    private val never = Future.Promise[Unit]()
    def readOrNull()(using Async): Chunk[Byte] | Null =
      val said = says
      if said == null then never.asFuture.await
      said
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

  test("a body is whole and in order where another request, on another thread, reads what comes of it") {
    // What goes wrong between two threads does so once in a while: most often as what is kept of a body is first more
    // than there was room to keep, which it is once in each.
    Io.run(using backend):
      for _ <- 1 to 1500 do exchanged()
  }

  private def exchanged()(using Io[backend.Interface], Async.Spawn): Unit =
    val frames = 400 // of four bytes, which count
    val elsewhere = Future.Promise[Unit]()
    val taking = Future.Promise[Unit]()
    def numbered(from: Int, until: Int): Array[Byte] =
      val out = new ByteArrayOutputStream()
      for count <- from until until do out.write(frame(0, 0, 1, count >>> 24, count >>> 16, count >>> 8, count))
      out.toByteArray
    var said = 0
    val connection = new Scripted({
      said += 1
      said match
        case 1 => ByteChunk.wrap(frame(4, 0, 0) ++ frame(1, 4, 1, 0x88))
        case 2 =>
          elsewhere.complete(Success(()))
          ByteChunk.wrap(numbered(0, 1))
        case 3 =>
          taking.asFuture.await
          ByteChunk.wrap(numbered(1, frames))
        case 4 => ByteChunk.wrap(frame(0, 1, 1) ++ frame(1, 5, 3, 0x88))
        case _ => null
    })
    val http2 = new Http2(connection, client = true, Chunk.empty, 64 * 1024)
    def request = HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty)
    val answer = http2.exchange(request)
    val other = Future(http2.exchange(request).status)
    elsewhere.asFuture.await // it is the other's to read the connection, for this one's body too
    val taken = Future.Promise[Array[Byte]]()
    val thread = new Thread(() =>
      taken.complete(Try(Async.blocking {
        val out = new ByteArrayOutputStream()
        var chunk = answer.body.readOrNull()
        taking.complete(Success(()))
        while chunk != null do
          out.write(chunk.toArray)
          chunk = answer.body.readOrNull()
        out.toByteArray
      }))
      taking.complete(Success(())) // whatever became of it
    )
    thread.setDaemon(true)
    thread.start()
    // A frame that was lost is waited for by both, for ever.
    val until = System.nanoTime() + 5.seconds.toNanos
    while taken.poll().isEmpty && System.nanoTime() < until do summon[AsyncOperations].sleep(1)
    assert(taken.poll().isDefined, "the body did not come to its end")
    val numbers = java.nio.ByteBuffer.wrap(taken.asFuture.await).asIntBuffer()
    val wrong = (0 until numbers.remaining()).find(i => numbers.get(i) != i)
    assertEquals(wrong, None)
    assertEquals(numbers.remaining(), frames)
    val status = other.await
    assertEquals(status, 200)
