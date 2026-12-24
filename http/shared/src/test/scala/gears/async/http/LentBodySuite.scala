package gears.async.http

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.Future
import gears.async.UnboundedChannel
import gears.async.io.Io
import gears.async.io.UnixAddress
import gears.async.streams.ByteChunk
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.net.Connection

import java.nio.charset.StandardCharsets.ISO_8859_1
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*

/** The body of a request, where something reads it still as the request has been answered. */
class LentBodySuite extends IoSuite:

  /** A connection that is read of what it is fed, and counts the reads that are under way. */
  private final class Fed extends Connection:
    private val fed = UnboundedChannel[Chunk[Byte]]()
    val begun = AtomicInteger()
    val underWay = AtomicInteger()
    val most = AtomicInteger()
    def feed(text: String): Unit = fed.sendImmediately(ByteChunk.wrap(text.getBytes(ISO_8859_1)))
    def readOrNull()(using Async): Chunk[Byte] | Null =
      val now = underWay.incrementAndGet()
      most.accumulateAndGet(now, math.max(_, _))
      begun.incrementAndGet()
      try fed.read().getOrElse(null)
      finally underWay.decrementAndGet(): Unit
    def write(bytes: Chunk[Byte])(using Async): Unit = ()
    def endOfOutput()(using Async): Unit = ()
    def abandon(): Unit = ()
    def reset(): Unit = ()
    def localAddress = UnixAddress("")
    def peerAddress = UnixAddress("")
    def readWithin(limit: FiniteDuration | Null): Unit = ()
    def readUntil(nanoTime: Long): Unit = ()
    def writeWithin(limit: FiniteDuration | Null): Unit = ()

  private def eventually(ready: => Boolean)(using AsyncOperations, Async): Boolean =
    val until = System.nanoTime() + 2.seconds.toNanos
    while !ready && System.nanoTime() < until do summon[AsyncOperations].sleep(1)
    ready

  test("a connection is read by one at a time, also where a request's body is read past its answer") {
    Io.run(using backend):
      for pipelining <- List(1, 2) do
        val connection = new Fed
        var reading: Future[Unit] | Null = null
        var answered = List.empty[String]
        // Of whoever serves the connection, and not of the request: it goes on after the answer.
        def goOn(body: ByteSource): Unit = reading = Future(while body.readOrNull() != null do ())
        val handler = HttpHandler: request =>
          answered = request.target :: answered
          if request.target == "/first" then
            val before = connection.begun.get
            goOn(request.body)
            val waits = eventually(connection.begun.get > before)
            assert(waits, "the body is waited for")
          HttpResponse(200, Nil, HttpBody.text("ok"))
        connection.feed("POST /first HTTP/1.1\r\nHost: a\r\nContent-Length: 10\r\n\r\nhello")
        val settings = HttpServer.Settings(pipelining = pipelining)
        val serving = Future(HttpServer.serveConnection(connection, secure = false, handler, settings))
        val over = eventually(serving.poll().isDefined)
        val clue = s"pipelining $pipelining"
        assertEquals(connection.most.get, 1, clue)
        // What is next on it begins where that read ends, which nobody here can tell.
        assert(over, s"the connection is not kept: $clue")
        assertEquals(answered, List("/first"), clue)
        serving.cancel()
        reading.nn.cancel()
  }
