package gears.async.http

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.CancelSignal
import gears.async.CancelSource
import gears.async.Future
import gears.async.UnboundedChannel
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.tcp
import gears.async.tls.Tls
import gears.async.tls.TlsContext
import gears.async.tls.TlsFixtures

import java.util.concurrent.TimeoutException
import scala.concurrent.duration.*
import scala.util.Try

/** HTTP/2, between this module's client and its server, over TCP on the loopback: spoken at once where the connection
  * is not secured, and agreed on where it is.
  */
class Http2Suite extends IoSuite:

  private def handler(using AsyncOperations): HttpHandler = HttpHandler: request =>
    request.target match
      case "/hello"  => HttpResponse(200, Seq(Header("X-Scheme", request.scheme)), HttpBody.text("hello"))
      case "/echo"   => HttpResponse(200, Nil, HttpBody.Bytes(Http1.all(request.body)))
      case "/stream" => HttpResponse(200, Nil, HttpBody.Streamed(request.body.reads))
      case "/length" => HttpResponse(200, Nil, HttpBody.text(Http1.all(request.body).length.toString))
      case "/ticks"  =>
        val line = Bytes.wrap("tick\n".getBytes("UTF-8"))
        HttpResponse(200, Nil, HttpBody.Streamed(Stream.ticks(5.millis).map(_ => line)))
      case "/slow" =>
        summon[AsyncOperations].sleep(400)
        HttpResponse(200, Nil, HttpBody.text("at last"))
      case "/slower" =>
        summon[AsyncOperations].sleep(250)
        HttpResponse(200, Nil, HttpBody.text("at last"))
      case "/large" =>
        val piece = Bytes.wrap(Array.fill[Byte](64 * 1024)('a'))
        HttpResponse(200, Nil, HttpBody.Streamed(Stream((1 to 64)*).map(_ => piece)))
      case "/nothing" => HttpResponse(204)
      case _          => HttpResponse(404)

  /** A server of `handler` for `body`, which is given where it is: secured with `context`, if there is one. */
  private def serving[T](
      context: TlsContext | Null = null,
      settings: HttpServer.Settings = HttpServer.Settings(),
      shutdown: CancelSignal = CancelSignal.never
  )(body: (String, Future[Unit]) => (Scope, Async.Spawn) ?=> T)(using Io[backend.Interface], Async.Spawn): T = Scope:
    val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
    val tls = if context == null then null else Tls.server(context)
    val serving = Future(HttpServer.serve(listener, handler, tls, settings, shutdown))
    try body(s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}", serving)
    finally serving.cancel()

  private val direct = HttpClient.Settings(priorKnowledge = true)

  private def text(client: HttpClient, request: HttpRequest[HttpBody])(using Async): String = Scope:
    new String(Http1.all(client.send(request).body), "UTF-8")

  test("requests at once go over one connection, each answered as it is ready") {
    Io.run(using backend):
      serving() { (authority, _) =>
        def request(target: String, body: HttpBody = HttpBody.Empty) =
          HttpRequest(if body == HttpBody.Empty then "GET" else "POST", "http", authority, target, Nil, body)
        val client = HttpClient(TlsFixtures.trusting, settings = direct)
        val hello = text(client, request("/hello"))
        assertEquals(hello, "hello")
        val echoed = text(client, request("/echo", HttpBody.text("a body")))
        assertEquals(echoed, "a body")
        val streamed = text(client, request("/stream", HttpBody.Streamed(Stream(Bytes.wrap("in pieces".getBytes)))))
        assertEquals(streamed, "in pieces")
        val statuses = Scope:
          (client.send(request("/nowhere")).status, client.send(request("/nothing")).status)
        assertEquals(statuses, (404, 204))
        val head = Scope:
          val response = client.send(request("/hello").copy(method = "HEAD"))
          (response.status, response.header("x-scheme"), Http1.all(response.body).length)
        assertEquals(head, (200, Some("http"), 0))
        // Three that each take a while, and one that takes none, all begun at once: the one is not kept waiting, and
        // the three take the time of one.
        val began = System.nanoTime()
        val slow = (1 to 3).map(_ => Future(text(client, request("/slow"))))
        val quick = Future {
          val answer = text(client, request("/hello"))
          (answer, (System.nanoTime() - began).nanos)
        }
        val (answer, after) = quick.await
        val all = slow.map(_.await)
        val took = (System.nanoTime() - began).nanos
        assertEquals(answer, "hello")
        assertEquals(all, Seq.fill(3)("at last"))
        assert(after < 300.millis, s"the quick one took $after")
        assert(took < 1.second, s"the three took $took")
        assertEquals(client.opened, 1, "connections opened")
      }
  }

  test("bodies larger than there is room for at once go both ways, held to their readers") {
    Io.run(using backend):
      serving() { (authority, _) =>
        val client = HttpClient(TlsFixtures.trusting, settings = direct)
        val large = Array.tabulate[Byte](3 * 1024 * 1024 + 17)(i => (i * 31 + i / 1000).toByte)
        val back = Scope:
          val response =
            // Taken whole before it is sent back: a client sends all of a request before it reads any of the answer,
            // so that one sent back as it came would wait on a client that waits on it.
            client.send(HttpRequest("POST", "http", authority, "/echo", Nil, HttpBody.Bytes(large)))
          Http1.all(response.body)
        assert(java.util.Arrays.equals(back, large), s"${back.length} bytes came back, of ${large.length}")
        // In pieces, of no length said before.
        val pieces = Stream(0.until(large.length, 70_000)*).map { at =>
          Bytes.wrap(java.util.Arrays.copyOfRange(large, at, math.min(at + 70_000, large.length)))
        }
        val counted = text(client, HttpRequest("POST", "http", authority, "/length", Nil, HttpBody.Streamed(pieces)))
        assertEquals(counted, large.length.toString)
        assertEquals(client.opened, 1)
      }
  }

  test("a body that is left is given up, and its connection goes on with the others") {
    Io.run(using backend):
      serving() { (authority, _) =>
        val client = HttpClient(TlsFixtures.trusting, settings = direct)
        def get(target: String) = HttpRequest("GET", "http", authority, target, Nil, HttpBody.Empty)
        val some = Scope:
          val body = client.send(get("/ticks")).body
          new String(body.readOrNull().nn.toArray, "UTF-8").take(4)
        assertEquals(some, "tick")
        for _ <- 1 to 3 do
          val hello = text(client, get("/hello"))
          assertEquals(hello, "hello")
        assertEquals(client.opened, 1)
      }
  }

  test("a connection that is secured speaks HTTP/2 where both ends offer it, and HTTP/1.1 where one does not") {
    Io.run(using backend):
      def atOnce(context: TlsContext, settings: HttpClient.Settings): Int =
        serving(context) { (authority, _) =>
          val client = HttpClient(TlsFixtures.trusting, settings = settings)
          def get(target: String) = HttpRequest("GET", "https", authority, target, Nil, HttpBody.Empty)
          // Read to its end, so that the connection is one to use again whatever it speaks.
          val scheme = Scope:
            val response = client.send(get("/hello"))
            Http1.all(response.body)
            response.header("x-scheme")
          assertEquals(scheme, Some("https"))
          val slow = (1 to 3).map(_ => Future(text(client, get("/slow"))))
          assertEquals(slow.map(_.await), Seq.fill(3)("at last"))
          client.opened
        }
      val both = atOnce(TlsFixtures.localhost.protocols("h2", "http/1.1"), HttpClient.Settings())
      assertEquals(both, 1, "connections where both ends speak HTTP/2")
      val server = atOnce(TlsFixtures.localhost.protocols("h2", "http/1.1"), HttpClient.Settings(http2 = false))
      assertEquals(server, 3, "connections where the client does not")
      val neither = atOnce(TlsFixtures.localhost, HttpClient.Settings())
      assertEquals(neither, 3, "connections where the server offers nothing")
  }

  test("requests begun at once, to a server nothing is open to, share a connection if it turns out to speak HTTP/2") {
    Io.run(using backend):
      def atOnce(context: TlsContext | Null, settings: HttpClient.Settings): Int =
        serving(context) { (authority, _) =>
          Scope: // the client's, which is over before the server is
            val client = HttpClient(TlsFixtures.trusting, settings = settings)
            val scheme = if context == null then "http" else "https"
            val slow = (1 to 4).map(_ =>
              Future(text(client, HttpRequest("GET", scheme, authority, "/slower", Nil, HttpBody.Empty)))
            )
            assertEquals(slow.map(_.await), Seq.fill(4)("at last"))
            client.opened
        }
      assertEquals(atOnce(TlsFixtures.localhost.protocols("h2", "http/1.1"), HttpClient.Settings()), 1, "agreed on")
      assertEquals(atOnce(null, direct), 1, "known beforehand")
      // Where it does not, each has its own, and none waits for another's response.
      val began = System.nanoTime()
      assertEquals(atOnce(TlsFixtures.localhost, HttpClient.Settings()), 4, "secured, and HTTP/1.1")
      assertEquals(atOnce(null, HttpClient.Settings()), 4, "not secured")
      val took = (System.nanoTime() - began).nanos
      assert(took < 1500.millis, s"two rounds of four requests of 250ms, each at once, took $took")
  }

  test("a server that is quiet is asked whether it is there, and given up if it says nothing") {
    Io.run(using backend):
      val pinging = direct.copy(responseTimeout = null, keepAlive = 100.millis)
      // One that answers: slower than the client asks after it, and there all the while.
      serving() { (authority, _) =>
        val client = HttpClient(settings = pinging)
        assertEquals(text(client, HttpRequest("GET", "http", authority, "/slow", Nil, HttpBody.Empty)), "at last")
        assertEquals(text(client, HttpRequest("GET", "http", authority, "/hello", Nil, HttpBody.Empty)), "hello")
        assertEquals(client.opened, 1)
      }
      // And one that takes what it is sent and says nothing.
      Scope:
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val silent = Future:
          Scope:
            val connection = listener.accept()
            while connection.readOrNull() != null do ()
        val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
        val client = HttpClient(settings = pinging)
        val began = System.nanoTime()
        val asked = scala.util.Try(text(client, HttpRequest("GET", "http", authority, "/hello", Nil, HttpBody.Empty)))
        val took = (System.nanoTime() - began).nanos
        assert(asked.failed.toOption.exists(_.isInstanceOf[java.io.IOException]), s"of a silent server: $asked")
        assert(asked.failed.get.getMessage.contains("ping"), asked.failed.get.getMessage)
        assert(took >= 190.millis && took < 2.seconds, s"given up after $took")
        silent.cancel()
  }

  test("a client that is quiet while it is answered is asked whether it is there, and given up if it says nothing") {
    Io.run(using backend):
      Scope:
        val ended = Future.Promise[scala.util.Try[Unit]]()
        val line = Bytes.wrap("tick\n".getBytes("UTF-8"))
        val held: HttpHandler = HttpHandler: request =>
          request.target match
            case "/held" =>
              val ticks = HttpBody.Streamed(Stream.ticks(1.second).map(_ => line))
              HttpResponse(200, Nil, HttpBody.Listened(ticks, result => ended.complete(scala.util.Success(result))))
            case _ =>
              summon[AsyncOperations].sleep(400)
              HttpResponse(200, Nil, HttpBody.text("at last"))
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val settings = HttpServer.Settings(keepAlive = 100.millis)
        val serving = Future(HttpServer.serve(listener, held, settings = settings))
        val address = listener.address.asInstanceOf[IpSocketAddress]
        val authority = s"localhost:${address.port}"
        // A client that waits for its response reads, and so answers: it is there all the while, and after.
        val client = HttpClient(settings = direct)
        assertEquals(text(client, HttpRequest("GET", "http", authority, "/slow", Nil, HttpBody.Empty)), "at last")
        summon[AsyncOperations].sleep(400) // with nothing under way, and nobody reading: not asked after
        assertEquals(text(client, HttpRequest("GET", "http", authority, "/slow", Nil, HttpBody.Empty)), "at last")
        assertEquals(client.opened, 1)
        // And one that has the head of a response and reads no more of it: nothing answers for it.
        Scope:
          val http2 = new Http2(tcp.connect(address), client = true, Bytes.empty, 64 * 1024)
          val answer = http2.exchange(HttpRequest("GET", "http", authority, "/held", Nil, HttpBody.Empty))
          assertEquals(answer.status, 200)
          val began = System.nanoTime()
          val result = ended.asFuture.await
          val took = (System.nanoTime() - began).nanos
          assert(result.isFailure, s"the response to a client that went quiet: $result")
          assert(took < 2.seconds, s"given up after $took")
        serving.cancel()
  }

  test("a body that is read after its request fails, and does not seem to have ended, whether all of it had come") {
    Io.run(using backend):
      Scope:
        val large = Array.tabulate[Byte](200_000)(i => (i * 31).toByte)
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val handler = HttpHandler(_ => HttpResponse(200, Nil, HttpBody.Bytes(large)))
        val serving = Future(HttpServer.serve(listener, handler))
        val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
        def get = HttpRequest("GET", "http", authority, "/", Nil, HttpBody.Empty)
        val client = HttpClient(settings = direct)
        for come <- List(true, false) do
          val kept = Scope:
            val body = client.send(get).body
            val first = body.readOrNull()
            assert(first != null && first.size < large.length)
            // Another's response, read to its end over the same connection: all of the first's comes before it.
            if come then Scope(Http1.all(client.send(get).body))
            body // kept past its scope, as code whose captures are not checked can
          val rest = Future(Http1.all(kept).length)
          val until = System.nanoTime() + 3_000_000_000L
          while rest.poll().isEmpty && System.nanoTime() < until do summon[AsyncOperations].sleep(10)
          val late = rest.poll()
          rest.cancel()
          assert(
            late.exists(_.failed.toOption.exists(_.isInstanceOf[java.io.IOException])),
            s"the rest of the body, all of it come: $come: $late"
          )
        // One that was read to its end has ended, whenever it is asked.
        val whole = Scope:
          val body = client.send(get).body
          assertEquals(Http1.all(body).length, large.length)
          body
        val after = whole.readOrNull()
        assertEquals(after, null)
        serving.cancel()
  }

  /** A connection to a server that says what `says` gives, and then nothing: what was written to it, and `wrote` done
    * as each write has been taken, with how many there have been. It takes data once `room` is done, if it is anything.
    */
  private final class Scripted(wrote: Int => Unit = _ => (), says: () => Bytes | Null = () => null)
      extends gears.async.streams.net.Connection:
    @volatile private var written = Array.emptyByteArray
    @volatile private var writes = 0
    private val never = Future.Promise[Unit]()
    var room: Future[Unit] | Null = null
    @volatile var waitsForRoom = false
    // How long it is given to take a write: now, and as each write was made.
    var limit: FiniteDuration | Null = null
    var limits = Seq.empty[FiniteDuration | Null]
    // Whether a read that has nothing takes the time it is given, where it is given one, and not for ever.
    var timesReads = false
    private var readLimit: FiniteDuration | Null = null
    def readOrNull()(using async: Async): Bytes | Null =
      val said = says()
      if said == null then
        val limit = readLimit
        if timesReads && limit != null then
          val passed = Future.Promise[Unit]()
          async.scheduler.schedule(limit, () => passed.complete(scala.util.Success(())))
          passed.asFuture.await
          throw new java.util.concurrent.TimeoutException(s"nothing within $limit")
        never.asFuture.await
      said
    def write(bytes: Bytes)(using Async): Unit =
      if room != null && bytes.size > 9 && bytes(3) == 0 then
        waitsForRoom = true
        room.nn.await
      limits = limits :+ limit
      written = written ++ bytes.toArray
      writes += 1
      wrote(writes)
    def endOfOutput()(using Async): Unit = ()
    def abandon(): Unit = ()
    def reset(): Unit = ()
    def localAddress: IpSocketAddress = IpSocketAddress(IpAddress.IPv4Loopback, 0)
    def peerAddress: IpSocketAddress = IpSocketAddress(IpAddress.IPv4Loopback, 0)
    def readWithin(limit: FiniteDuration | Null): Unit = readLimit = limit
    def readUntil(nanoTime: Long): Unit = ()
    def writeWithin(limit: FiniteDuration | Null): Unit = this.limit = limit

    /** How many writes it has taken. */
    def count: Int = writes

    /** Whether what was written begins as HTTP/2 does. */
    def begins: Boolean = written.take(Http2.Preface.length).sameElements(Http2.Preface)

    /** The kinds of the frames that were sent of `stream`, after the preface. */
    def sent(stream: Int): Seq[Int] = frames(stream).map(_(0))

    /** How many bytes of data were sent of `stream`. */
    def data(stream: Int): Int = frames(stream).collect { case (0, size) => size }.sum

    private def frames(stream: Int): Seq[(Int, Int)] =
      val kinds = Seq.newBuilder[(Int, Int)]
      var at = Http2.Preface.length
      while at + 9 <= written.length do
        def byte(i: Int) = written(at + i) & 0xff
        val size = (byte(0) << 16) | (byte(1) << 8) | byte(2)
        if ((byte(5) << 24) | (byte(6) << 16) | (byte(7) << 8) | byte(8)) == stream then kinds += ((byte(3), size))
        at += 9 + size
      kinds.result()

  test("a server is told of a request that is cancelled, as its head is written or as its response is waited for") {
    Io.run(using backend):
      // With and without a limit to how long a write may take, which decides how a write is cancelled.
      for limit <- List(null, 10.seconds); asWritten <- List(true, false) do
        var asking: Future[Int] | Null = null
        // The first write is this end's settings, and the second the request's head.
        val connection = new Scripted(count => if asWritten && count == 2 then asking.nn.cancel())
        val http2 = new Http2(connection, client = true, Bytes.empty, 64 * 1024)
        http2.sendingWithin(limit)
        val go = Future.Promise[Unit]()
        val request = Future:
          go.asFuture.await
          http2.exchange(HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty)).status
        asking = request
        go.complete(scala.util.Success(()))
        if !asWritten then
          while connection.sent(1).isEmpty do summon[AsyncOperations].sleep(5)
          summon[AsyncOperations].sleep(20)
          request.cancel()
        val outcome = request.awaitResult
        val clue = s"write limit $limit, cancelled as the head was written: $asWritten"
        assert(outcome.isFailure, clue)
        assertEquals(connection.sent(1), Seq(1, 3), s"the head, and then a reset; $clue")
        assertEquals(http2.active, 0, clue)
        // Nothing interrupts the reset, and so the peer has a time to take it, and what it had again after.
        assert(connection.limits.last != null, clue)
        assertEquals(connection.limit, limit, clue)
  }

  test("a connection whose first request is cancelled as it begins is begun by the next") {
    Io.run(using backend):
      val connection = new Scripted()
      val http2 = new Http2(connection, client = true, Bytes.empty, 64 * 1024)
      def asking()(using Async) =
        http2.exchange(HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty)).status
      val waits = Future.Promise[Unit]()
      val first = Future:
        try waits.asFuture.await
        catch case _: java.util.concurrent.CancellationException => ()
        asking() // cancelled before it has written anything
      first.cancel()
      val outcome = first.awaitResult
      assert(outcome.isFailure)
      val second = Future(asking())
      while connection.count == 0 do summon[AsyncOperations].sleep(5)
      assert(connection.begins, "a request was sent over a connection that was not begun")
      second.cancel()
  }

  test("a connection is begun before any of the requests that are first made of it at once") {
    Io.run(using backend):
      for round <- 1 to 300 do
        val connection = new Scripted()
        val http2 = new Http2(connection, client = true, Bytes.empty, 64 * 1024)
        val go = Future.Promise[Unit]()
        val all = List.fill(4):
          Future:
            go.asFuture.await
            http2.exchange(HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty)).status
        go.complete(scala.util.Success(()))
        while connection.count < 5 do summon[AsyncOperations].`yield`()
        assert(connection.begins, s"a request was sent first, in round $round")
        all.foreach(_.cancel())
  }

  test("a request that is cancelled does not wait for another's write, after which the server is told of it") {
    Io.run(using backend):
      val connection = new Scripted()
      val http2 = new Http2(connection, client = true, Bytes.empty, 64 * 1024)
      val room = Future.Promise[Unit]()
      connection.room = room.asFuture
      val first = Future:
        http2.exchange(HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty)).status
      while connection.sent(1).isEmpty do summon[AsyncOperations].sleep(5)
      val second = Future:
        val body = HttpBody.text("what the server has no room for")
        http2.exchange(HttpRequest("POST", "http", "localhost", "/", Nil, body)).status
      while connection.sent(3).isEmpty do summon[AsyncOperations].sleep(5)
      summon[AsyncOperations].sleep(20) // by when it writes the body
      first.cancel()
      val outcome = first.awaitResult
      assert(outcome.isFailure)
      assertEquals(connection.sent(1), Seq(1))
      room.complete(scala.util.Success(()))
      val until = System.nanoTime() + 5.seconds.toNanos
      while connection.sent(1).size < 2 && System.nanoTime() < until do summon[AsyncOperations].sleep(5)
      assertEquals(connection.sent(1), Seq(1, 3))
      assertEquals(connection.sent(3).take(2), Seq(1, 0))
      second.cancel()
      val rest = second.awaitResult
      assert(rest.isFailure)
  }

  test("what a request that is cancelled was to send, and did not, is room for the others") {
    Io.run(using backend):
      val connection = new Scripted()
      val http2 = new Http2(connection, client = true, Bytes.empty, 64 * 1024)
      def post(body: HttpBody) = HttpRequest("POST", "http", "localhost", "/", Nil, body)
      def of(size: Int) = new Array[Byte](size)
      val room = Future.Promise[Unit]()
      connection.room = room.asFuture
      // The one that is to be cancelled has its head sent, and its body only once another has the turn to write.
      val go = Future.Promise[Unit]()
      val cancelled = Future:
        http2
          .exchange(post(HttpBody.Streamed(Stream.evalSink(go.asFuture.await) ++ Stream(Bytes.wrap(of(60000))))))
          .status
      val begun = eventually(connection.sent(1).nonEmpty)
      assert(begun, "the first has its head sent")
      val writer = Future(http2.exchange(post(HttpBody.Bytes(of(100)))).status)
      val turn = eventually(connection.waitsForRoom)
      assert(turn, "the second has the turn to write")
      go.complete(scala.util.Success(()))
      summon[AsyncOperations].sleep(50) // by when it waits for the turn, with what it is to write counted
      cancelled.cancel()
      val outcome = cancelled.awaitResult
      assert(outcome.isFailure)
      room.complete(scala.util.Success(()))
      // All that a connection has room for to begin with, but for what the second sent.
      val rest = 65535 - 100
      val last = Future(http2.exchange(post(HttpBody.Bytes(of(rest)))).status)
      eventually(connection.data(5) == rest)
      val sent = (connection.data(1), connection.data(3), connection.data(5))
      writer.cancel()
      last.cancel()
      assertEquals(sent, (0, 100, rest))
  }

  // What a write to a tunnel can have to wait for: room the peer makes, which this one reads for or another request
  // does, whose read began before and is not to be over; and the turn to write, which another's write has.
  for waitsFor <- List("room, as it reads", "room, as another reads", "another's write") do
    test(s"a write to a tunnel has the time it was given, and no more, waiting for $waitsFor") {
      Io.run(using backend):
        def framed(kind: Int, flags: Int, stream: Int, payload: Array[Byte]): Bytes =
          val head = Array[Byte](0, 0, payload.length.toByte, kind.toByte, flags.toByte, 0, 0, 0, stream.toByte)
          Bytes.wrap(head ++ payload)
        // The server's settings: that there may be tunnels, and that a stream has no room to begin with, or as usual.
        val roomless = if waitsFor == "another's write" then Array.emptyByteArray else Array[Byte](0, 4, 0, 0, 0, 0)
        val agreed = new Hpack.Encoder().encode(Seq(Header(":status", "200")))
        val says = scala.collection.mutable.Queue(
          framed(4, 0, 0, Array[Byte](0, 8, 0, 0, 0, 1) ++ roomless),
          framed(1, 4, 1, agreed)
        )
        val connection = new Scripted(says = () => if says.isEmpty then null else says.dequeue())
        connection.timesReads = waitsFor == "room, as it reads"
        val http2 = new Http2(connection, client = true, Bytes.empty, 64 * 1024)
        val allowed = http2.tunnels()
        assert(allowed, "the server lets there be tunnels")
        val tunnelled = http2.tunnel(HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty), "websocket")
        val tunnel = tunnelled.connection
        val room = Future.Promise[Unit]()
        val other =
          if waitsFor == "room, as it reads" then null
          else if waitsFor == "room, as another reads" then
            val other = Future(http2.exchange(HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty)).status)
            val begun = eventually(connection.sent(3).nonEmpty)
            assert(begun, "another request is sent")
            summon[AsyncOperations].sleep(50) // by when it reads
            other
          else
            connection.room = room.asFuture
            val body = HttpBody.Bytes(new Array[Byte](100))
            val other = Future(http2.exchange(HttpRequest("POST", "http", "localhost", "/", Nil, body)).status)
            val turn = eventually(connection.waitsForRoom)
            assert(turn, "another has the turn to write")
            other
        tunnel.writeWithin(50.millis)
        val writing = Future(tunnel.write(Bytes.wrap(Array[Byte](1, 2, 3))))
        val over = eventually(writing.poll().nonEmpty)
        val outcome = writing.poll()
        // Whatever came of it, so that nothing here waits for ever.
        writing.cancel()
        room.complete(scala.util.Success(()))
        val sent = waitsFor != "another's write" || eventually(connection.data(1) == 3)
        if other != null then other.cancel()
        assert(over, "the write is over")
        if waitsFor == "another's write" then
          assert(outcome.exists(_.isSuccess), s"what came of it: $outcome")
          assert(sent, "it is written once the other's is")
        else
          val late = outcome.exists(_.failed.toOption.exists(_.isInstanceOf[java.util.concurrent.TimeoutException]))
          assert(late, s"what came of it: $outcome")
    }

  test("a reader that is cancelled as it makes room for more of every stream has it made all the same") {
    Io.run(using backend):
      var asking: Future[Unit] | Null = null
      var said = 0
      val pieces = 128 // of 16 KB: 2 MB, which is what the server is told of at once
      val connection = new Scripted(says = () =>
        said += 1
        if said == 1 then Bytes.wrap(frame(4, 0, 0, Array.emptyByteArray) ++ frame(1, 4, 1, Array(0x88.toByte)))
        else if said <= pieces + 1 then
          if said == pieces + 1 then asking.nn.cancel()
          Bytes.wrap(frame(0, 0, 1, new Array[Byte](16 * 1024)))
        else null)
      val http2 = new Http2(connection, client = true, Bytes.empty, 64 * 1024)
      val go = Future.Promise[Unit]()
      val request = Future:
        go.asFuture.await
        val answer = http2.exchange(HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty))
        while answer.body.readOrNull() != null do ()
      asking = request
      go.complete(scala.util.Success(()))
      val outcome = request.awaitResult
      assert(outcome.isFailure)
      assertEquals(said, pieces + 1)
      // The first is of the window that every connection begins with.
      assertEquals(connection.sent(0).count(_ == 8), 2)
  }

  /** Has a reader of a body cancelled as the `last` of what the server says of it has been read, while another request
    * has the turn to write: what is written after, of the connection and of the body's stream, and what the next read
    * of the body gives, if anything.
    */
  private def cancelledWithNoTurn(before: Int, last: Array[Byte])(using
      Io[backend.Interface],
      Async.Spawn
  ): (Seq[Int], Seq[Int], Option[Try[Bytes | Null]]) =
    var asking: Future[Unit] | Null = null
    var said = 0
    val connection = new Scripted(says = () =>
      said += 1
      if said == 1 then Bytes.wrap(frame(4, 0, 0, Array.emptyByteArray) ++ frame(1, 4, 1, Array(0x88.toByte)))
      else if said <= before + 1 then Bytes.wrap(frame(0, 0, 1, new Array[Byte](16 * 1024)))
      else if said == before + 2 then
        asking.nn.cancel()
        Bytes.wrap(last)
      else null)
    val room = Future.Promise[Unit]()
    connection.room = room.asFuture
    val http2 = new Http2(connection, client = true, Bytes.empty, 64 * 1024)
    val answer = http2.exchange(HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty))
    val other = Future:
      http2.exchange(HttpRequest("POST", "http", "localhost", "/", Nil, HttpBody.text("no room for this"))).status
    val turn = eventually(connection.waitsForRoom)
    assert(turn, "the other has the turn to write")
    val (all, own) = (connection.sent(0).size, connection.sent(1).size)
    val go = Future.Promise[Unit]()
    val reading = Future:
      go.asFuture.await
      while answer.body.readOrNull() != null do ()
    asking = reading
    go.complete(scala.util.Success(()))
    val outcome = reading.awaitResult
    assert(outcome.isFailure)
    assertEquals(said, before + 2)
    room.complete(scala.util.Success(()))
    val next = Future(answer.body.readOrNull())
    eventually(next.poll().isDefined && connection.sent(0).size > all)
    val result = (connection.sent(0).drop(all), connection.sent(1).drop(own), next.poll())
    next.cancel()
    other.cancel()
    result

  test("a read of a body that is cancelled as it says there is room again has taken nothing") {
    Io.run(using backend):
      // The peer is told of a stream's room once half of it has been taken.
      val last = Array.tabulate[Byte](16 * 1024)(i => (i % 100 + 1).toByte)
      val before = Http2.Window / 2 / (16 * 1024) - 1
      val (_, stream, next) = cancelledWithNoTurn(before, frame(0, 0, 1, last))
      assertEquals(next.map(_.get.nn.toArray.toSeq), Some(last.toSeq))
      assertEquals(stream, Seq(8), "the peer is told of the room, and once")
  }

  test("what the peer asked is answered, also where whoever read it is cancelled before it could be") {
    Io.run(using backend):
      val (ping, _, _) = cancelledWithNoTurn(1, frame(6, 0, 0, new Array[Byte](8)))
      assertEquals(ping, Seq(6))
      val (settings, _, _) = cancelledWithNoTurn(1, frame(4, 0, 0, Array.emptyByteArray))
      assertEquals(settings, Seq(4))
  }

  /** A connection that is read of what it is fed: bytes, or a failure for one read. */
  private final class Fed extends gears.async.streams.net.Connection:
    private val fed = UnboundedChannel[Bytes | Throwable]()
    val readsBegun = java.util.concurrent.atomic.AtomicInteger() // begun
    val writes = java.util.concurrent.atomic.AtomicInteger()
    def feed(next: Bytes | Throwable): Unit = fed.sendImmediately(next)
    def readOrNull()(using Async): Bytes | Null =
      readsBegun.incrementAndGet()
      fed.read() match
        case Right(e: Throwable) => throw e
        case Right(bytes: Bytes) => bytes
        case Left(_)             => null
    def write(bytes: Bytes)(using Async): Unit = writes.incrementAndGet(): Unit
    def endOfOutput()(using Async): Unit = ()
    def abandon(): Unit = ()
    def reset(): Unit = ()
    def localAddress: IpSocketAddress = IpSocketAddress(IpAddress.IPv4Loopback, 0)
    def peerAddress: IpSocketAddress = IpSocketAddress(IpAddress.IPv4Loopback, 0)
    def readWithin(limit: FiniteDuration | Null): Unit = ()
    def readUntil(nanoTime: Long): Unit = ()
    def writeWithin(limit: FiniteDuration | Null): Unit = ()

  /** Waits until `ready`, and not for ever: whether it came to be. */
  private def eventually(ready: => Boolean)(using AsyncOperations, Async): Boolean =
    val until = System.nanoTime() + 2.seconds.toNanos
    while !ready && System.nanoTime() < until do summon[AsyncOperations].sleep(1)
    ready

  /** What another request is answered with, where the one that reads the connection stops for as long as `stopped`
    * says, with the first `at` bytes of that answer read.
    */
  private def interrupted(answer: Array[Byte], at: Int, cancelled: Boolean)(using
      Io[backend.Interface],
      Async.Spawn
  ): Option[Try[String]] =
    val connection = new Fed
    val http2 = new Http2(connection, client = true, Bytes.empty, 64 * 1024)
    def request = HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty)
    connection.feed(Bytes.wrap(frame(4, 0, 0, Array.emptyByteArray) ++ frame(1, 4, 1, Array(0x88.toByte))))
    val first = http2.exchange(request)
    val before = connection.readsBegun.get
    val reading = Future(first.body.readOrNull())
    val begun = eventually(connection.readsBegun.get > before)
    assert(begun, "the first reads the connection")
    val written = connection.writes.get
    val second = Future:
      val its = http2.exchange(request)
      its.headers.find(_.name == "x-long").fold("none")(_.value) + ", " + new String(Http1.all(its.body), "UTF-8")
    val asked = eventually(connection.writes.get > written)
    assert(asked, "the second is asked for")
    if at > 0 then
      val read = connection.readsBegun.get
      connection.feed(Bytes.wrap(answer.take(at)))
      val more = eventually(connection.readsBegun.get > read)
      assert(more, s"what was fed is read, to $at")
    if cancelled then
      reading.cancel()
      reading.awaitResult: Unit
    else connection.feed(new TimeoutException("nothing in time"))
    if at < answer.length then connection.feed(Bytes.wrap(answer.drop(at)))
    eventually(second.poll().isDefined)
    val outcome = second.poll()
    second.cancel()
    reading.cancel()
    outcome

  test("a frame that whoever reads the connection stops in the middle of is read on by the next") {
    Io.run(using backend):
      def literal(name: String, value: String) =
        Array[Byte](0, name.length.toByte) ++ name.getBytes ++ Array(value.length.toByte) ++ value.getBytes
      // Headers in two frames, a body in another, and its end.
      val answer = frame(1, 0, 3, Array(0x88.toByte)) ++ frame(9, 4, 3, literal("x-long", "yes")) ++
        frame(0, 0, 3, "hello".getBytes) ++ frame(0, 1, 3, Array.emptyByteArray)
      for cancelled <- List(true, false); at <- 0 until answer.length do
        val outcome = interrupted(answer, at, cancelled)
        assertEquals(outcome, Some(scala.util.Success("yes, hello")), s"stopped at $at, cancelled: $cancelled")
  }

  private def frame(kind: Int, flags: Int, stream: Int, payload: Array[Byte]): Array[Byte] =
    Array[Byte](
      0,
      (payload.length >>> 8).toByte,
      payload.length.toByte,
      kind.toByte,
      flags.toByte,
      (stream >>> 24).toByte,
      (stream >>> 16).toByte,
      (stream >>> 8).toByte,
      stream.toByte
    ) ++ payload

  /** What a server has sent a client that only listens: the pings it answered, why it left, if it did, and the streams
    * it gave up, with why.
    */
  private final case class Heard(answered: Int = 0, left: Option[Int] = None, resets: Seq[(Int, Int)] = Nil)

  /** What a server at `port` makes of `frames`, sent at once by a client that says nothing else: it is read until what
    * was heard is `enough`, or the connection ends.
    */
  private def heard(port: Int, frames: Seq[Array[Byte]], settings: Array[Byte] = Array.emptyByteArray)(
      enough: Heard => Boolean
  )(using Io[backend.Interface], Async): Heard = Scope:
    val connection = tcp.connect(IpSocketAddress(IpAddress.IPv4Loopback, port))
    val out = new java.io.ByteArrayOutputStream()
    out.write(Http2.Preface)
    out.write(frame(4, 0, 0, settings))
    frames.foreach(out.write)
    connection.write(Bytes.wrap(out.toByteArray))
    var held = Array.emptyByteArray
    var all = Heard()
    var more = true
    def int(at: Int): Int =
      ((held(at) & 0xff) << 24) | ((held(at + 1) & 0xff) << 16) | ((held(at + 2) & 0xff) << 8) | (held(at + 3) & 0xff)
    while more do
      var parsing = true
      while parsing do
        if held.length < 9 then parsing = false
        else
          val length = ((held(0) & 0xff) << 16) | ((held(1) & 0xff) << 8) | (held(2) & 0xff)
          if held.length < 9 + length then parsing = false
          else
            if held(3) == 6 && (held(4) & 1) != 0 then all = all.copy(answered = all.answered + 1)
            if held(3) == 7 then all = all.copy(left = Some(int(13)))
            if held(3) == 3 then all = all.copy(resets = all.resets :+ (int(5), int(9)))
            held = held.drop(9 + length)
      if enough(all) || all.left.nonEmpty then more = false
      else
        val chunk =
          try connection.readOrNull()
          catch case _: java.io.IOException => null
        if chunk == null then more = false else held = held ++ chunk.toArray
    all

  private def sent(port: Int, frames: Seq[Array[Byte]], pings: Int)(using
      Io[backend.Interface],
      Async
  ): (Int, Option[Int]) =
    val all = heard(port, frames)(_.answered == pings)
    (all.answered, all.left)

  private def ping = frame(6, 0, 0, new Array[Byte](8))

  /** How many frames that ask for nothing a peer may send at once, unless a server says otherwise. */
  private val Burst = Http2Limits().idleFrames

  test(
    "a client that sends more pings than it has any use for has its connection ended, and one that sends some has not"
  ) {
    Io.run(using backend):
      serving() { (authority, _) =>
        val port = authority.substring(authority.indexOf(':') + 1).toInt
        assertEquals(sent(port, Seq.fill(200)(ping), 200), (200, None))
        val (answered, left) = sent(port, Seq.fill(3 * Burst)(ping), 3 * Burst)
        assert(answered < Burst + 200, s"$answered pings were answered")
        assertEquals(left, Some(11), "why the server left: ENHANCE_YOUR_CALM")
      }
  }

  test("a request whose headers are malformed is refused, and its connection goes on") {
    Io.run(using backend):
      serving() { (authority, _) =>
        val port = authority.substring(authority.indexOf(':') + 1).toInt
        val head =
          Seq(
            Header(":method", "GET"),
            Header(":scheme", "http"),
            Header(":authority", authority),
            Header(":path", "/")
          )
        // The request of stream 1 with `headers`, a sound one after it on stream 3, and a ping: the streams refused.
        // Encoded by hand, each header as it is given and none remembered: an encoder would put a name in lower case.
        def block(headers: Seq[Header]): Array[Byte] =
          def text(of: String): Array[Byte] =
            val bytes = of.getBytes("ISO-8859-1")
            assert(bytes.length < 127)
            bytes.length.toByte +: bytes
          headers.flatMap(header => (0: Byte) +: (text(header.name) ++ text(header.value))).toArray
        def refused(headers: Seq[Header]): Seq[(Int, Int)] =
          val frames = Seq(frame(1, 5, 1, block(headers)), frame(1, 5, 3, block(head)), ping)
          heard(port, frames)(_.answered == 1).resets
        val malformed = Seq(
          "a line's end in a value" -> (head :+ Header("x-a", "b\r\nx-c: d")),
          "a line feed in a value" -> (head :+ Header("x-a", "b\nc")),
          "a zero in a value" -> (head :+ Header("x-a", "b\u0000c")),
          "a value that begins with a space" -> (head :+ Header("x-a", " b")),
          "a value that ends with a tab" -> (head :+ Header("x-a", "b\t")),
          "a name in upper case" -> (head :+ Header("X-A", "b")),
          "a name with a space in it" -> (head :+ Header("x a", "b")),
          "a name that is empty" -> (head :+ Header("", "b")),
          "a header of the connection's" -> (head :+ Header("connection", "close")),
          "transfer-encoding" -> (head :+ Header("transfer-encoding", "chunked")),
          "te that is not trailers" -> (head :+ Header("te", "gzip")),
          "a pseudo-header after a header" -> (head.take(3) ++ Seq(Header("x-a", "b"), head(3))),
          "a pseudo-header twice" -> (head :+ Header(":path", "/other")),
          "a pseudo-header that is not one" -> (head :+ Header(":foo", "b")),
          "a response's pseudo-header" -> (head :+ Header(":status", "200"))
        )
        for (what, headers) <- malformed do
          assertEquals(refused(headers), Seq((1, 1)), s"$what: stream 1 given up as PROTOCOL_ERROR, and stream 3 not")
        // And what is sound is not refused.
        assertEquals(refused(head ++ Seq(Header("te", "trailers"), Header("x-a", "b c"))), Nil)
      }
  }

  test("a header that cannot be sent over HTTP/2 is not sent") {
    Io.run(using backend):
      Scope:
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val broken: HttpHandler = HttpHandler: request =>
          HttpResponse(200, Seq(Header("x-a", "b\r\nx-c: d")), HttpBody.text("not sent"))
        val serving = Future(HttpServer.serve(listener, broken))
        val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
        val client = HttpClient(settings = direct)
        // A server's handler that answers with one: its failure, as over HTTP/1.1.
        Scope:
          val answer = client.send(HttpRequest("GET", "http", authority, "/", Nil, HttpBody.Empty))
          assertEquals(answer.status, 500)
          assert(answer.headers.forall(_.name != "x-c"), answer.headers)
        // A client asked to send one: the caller's mistake, and nothing is sent.
        intercept[IllegalArgumentException]:
          Scope:
            client.send(HttpRequest("GET", "http", authority, "/", Seq(Header("x-a", "b\nc")), HttpBody.Empty)): Unit
        serving.cancel()
  }

  test("a client that sends more resets, settings, priorities or empty data than it has any use for is ended as well") {
    Io.run(using backend):
      serving() { (authority, _) =>
        val port = authority.substring(authority.indexOf(':') + 1).toInt
        val kinds = Seq(
          "resets" -> frame(3, 0, 1, Array[Byte](0, 0, 0, 8)),
          "settings" -> frame(4, 0, 0, Array.emptyByteArray),
          "priorities" -> frame(2, 0, 1, Array[Byte](0, 0, 0, 0, 16)),
          "empty data" -> frame(0, 0, 1, Array.emptyByteArray)
        )
        for (name, one) <- kinds do
          // Some, and then a ping to see that the server is still there: and far too many, after which it is not.
          assertEquals(sent(port, Seq.fill(200)(one) :+ ping, 1), (1, None), name)
          assertEquals(sent(port, Seq.fill(3 * Burst)(one) :+ ping, 1), (0, Some(11)), name)
        // They are counted together: too many between them is too many.
        val mixed = Seq.fill(Burst)(kinds.map(_(1))).flatten
        assertEquals(sent(port, mixed :+ ping, 1), (0, Some(11)), "of each, in turn")
      }
  }

  test("a server holds its clients to the limits it was given, stricter or laxer than they are otherwise") {
    Io.run(using backend):
      def pinged(limits: Http2Limits, pings: Int): (Int, Option[Int]) =
        serving(settings = HttpServer.Settings(http2Limits = limits)) { (authority, _) =>
          val port = authority.substring(authority.indexOf(':') + 1).toInt
          sent(port, Seq.fill(pings)(ping), pings)
        }
      // Stricter: twenty at once and none given back, where a thousand would otherwise be nothing. The settings a
      // client begins with are one of them.
      val strict = Http2Limits(idleFrames = 20, idleFramesPerSecond = 0)
      assertEquals(pinged(strict, 19), (19, None))
      val (answered, left) = pinged(strict, 200)
      assertEquals(left, Some(11))
      assert(answered <= 20, s"$answered pings were answered, of the 20 there were to be")
      // Laxer: three times what would otherwise end the connection, all answered.
      val lax = Http2Limits(idleFrames = 4 * Burst)
      assertEquals(pinged(lax, 3 * Burst), (3 * Burst, None))
      // And of window updates: more than there would otherwise be, and all taken.
      val updates = Seq.fill(200)(frame(8, 0, 0, Array[Byte](0, 0, 0, 1)))
      val taking = serving(settings = HttpServer.Settings(http2Limits = Http2Limits(windowUpdatesPerFrame = 500))) {
        (authority, _) => sent(authority.substring(authority.indexOf(':') + 1).toInt, updates :+ ping, 1)
      }
      assertEquals(taking, (1, None))
      intercept[IllegalArgumentException](Http2Limits(idleFrames = 0))
      intercept[IllegalArgumentException](Http2Limits(idleFramesPerSecond = -1))
      intercept[IllegalArgumentException](Http2Limits(windowUpdatesPerFrame = 0))
  }

  test("a client holds its servers to the limits it was given, too") {
    Io.run(using backend):
      // A server that answers nothing, and sends two hundred pings.
      def asked(limits: Http2Limits): Throwable = Scope:
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val pinging = Future:
          Scope:
            val connection = listener.accept()
            val out = new java.io.ByteArrayOutputStream()
            out.write(frame(4, 0, 0, Array.emptyByteArray))
            for _ <- 1 to 200 do out.write(ping)
            connection.write(Bytes.wrap(out.toByteArray))
            while connection.readOrNull() != null do ()
        val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
        val client = HttpClient(settings = direct.copy(responseTimeout = 1.second, http2Limits = limits))
        val failed = scala.util.Try(text(client, HttpRequest("GET", "http", authority, "/", Nil, HttpBody.Empty)))
        pinging.cancel()
        failed.failed.get
      // As it is otherwise, they are nothing, and what fails the request is that it is not answered.
      val patient = asked(Http2Limits())
      assert(patient.isInstanceOf[java.util.concurrent.TimeoutException], s"with room for them: $patient")
      val strict = asked(Http2Limits(idleFrames = 20, idleFramesPerSecond = 0))
      assert(strict.isInstanceOf[java.io.IOException] && strict.getMessage.contains("pings"), s"with none: $strict")
  }

  test("a client that gives back room it was sent nothing to make has its connection ended") {
    Io.run(using backend):
      serving() { (authority, _) =>
        val port = authority.substring(authority.indexOf(':') + 1).toInt
        def updates(count: Int) = Seq.fill(count)(frame(8, 0, 0, Array[Byte](0, 0, 0, 1)))
        // A few, as a client that sets its window out does, and then a ping to see that the server is still there.
        assertEquals(sent(port, updates(5) :+ ping, 1), (1, None))
        assertEquals(sent(port, updates(200) :+ ping, 1), (0, Some(11)))
      }
  }

  /** `under`, of which one write is cut in two: the first write of the frames `cut` says, half of which is written
    * before `let` is completed, and the rest after, if whoever writes still waits.
    */
  private final class Halved(under: gears.async.streams.net.Connection, cut: Array[Byte] => Boolean)
      extends gears.async.streams.net.Connection:
    @volatile private var armed = true
    val reached = Future.Promise[Unit]()
    val let = Future.Promise[Unit]()
    def readOrNull()(using Async): gears.async.streams.Bytes | Null = under.readOrNull()
    def write(bytes: gears.async.streams.Bytes)(using Async): Unit =
      val all = bytes.toArray
      if armed && cut(all) then
        armed = false
        under.write(Bytes.wrap(all.take(all.length / 2)))
        reached.complete(scala.util.Success(()))
        let.asFuture.await
        under.write(Bytes.wrap(all.drop(all.length / 2)))
      else under.write(bytes)
    def endOfOutput()(using Async): Unit = under.endOfOutput()
    def abandon(): Unit = under.abandon()
    @volatile var wasReset = false
    def reset(): Unit = wasReset = true
    def localAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = under.localAddress
    def peerAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = under.peerAddress
    def readWithin(limit: FiniteDuration | Null): Unit = ()
    def readUntil(nanoTime: Long): Unit = ()
    def writeWithin(limit: FiniteDuration | Null): Unit = ()

  /** A server over a connection in memory, whose answer to stream 1 is cut in two, and a client that gives that stream
    * up while the answer is half written, and then asks again on stream 3. What the client was sent, as whole frames
    * (kind, stream), with whatever was left over, and whether the server reset the connection.
    */
  private def halved(
      settings: HttpServer.Settings
  )(using Io[backend.Interface], Async.Spawn, AsyncOperations): (Seq[(Int, Int)], Int, Boolean) =
    val (near, far) = pair()
    def stream(of: Array[Byte]): Int =
      ((of(5) & 0x7f) << 24) | ((of(6) & 0xff) << 16) | ((of(7) & 0xff) << 8) | (of(8) & 0xff)
    val server = new Halved(far, frames => frames.length >= 9 && frames(3) == 1 && stream(frames) == 1)
    val hello: HttpHandler = HttpHandler(_ => HttpResponse(200, Nil, HttpBody.text("hello")))
    val serving = Future(HttpServer.serveConnection(server, secure = false, hello, settings))
    val received = new java.io.ByteArrayOutputStream
    val reading = Future:
      var chunk = near.readOrNull()
      while chunk != null do
        received.synchronized(received.write(chunk.toArray))
        chunk = near.readOrNull()
    val encoder = new Hpack.Encoder
    def asked(stream: Int) = frame(
      1,
      0x5,
      stream,
      encoder.encode(
        Seq(
          Header(":method", "GET"),
          Header(":scheme", "http"),
          Header(":authority", "localhost"),
          Header(":path", "/")
        )
      )
    )
    near.write(Bytes.wrap(Http2.Preface ++ frame(4, 0, 0, Array.emptyByteArray) ++ asked(1)))
    server.reached.asFuture.await
    near.write(Bytes.wrap(frame(3, 0, 1, Array[Byte](0, 0, 0, 8)))) // given up: CANCEL
    summon[AsyncOperations].sleep(200)
    server.let.complete(scala.util.Success(()))
    near.write(Bytes.wrap(asked(3)))
    summon[AsyncOperations].sleep(200)
    serving.cancel()
    reading.cancel()
    var held = received.synchronized(received.toByteArray)
    val frames = Seq.newBuilder[(Int, Int)]
    var parsing = true
    while parsing do
      val length = if held.length < 9 then -1 else ((held(0) & 0xff) << 16) | ((held(1) & 0xff) << 8) | (held(2) & 0xff)
      if length < 0 || held.length < 9 + length then parsing = false
      else
        frames += ((held(3).toInt, stream(held)))
        held = held.drop(9 + length)
    (frames.result(), held.length, server.wasReset)

  test("a frame whose writer is cancelled is written whole, where the peer is given a time to take it") {
    Io.run(using backend):
      val (frames, left, reset) = halved(HttpServer.Settings())
      assert(!reset, "the connection is kept")
      assertEquals(left, 0, s"what was sent is whole frames: $frames")
      assert(frames.contains((1, 1)), s"the answer that was being written: $frames")
      // And the connection is as it was: the request after is answered, head and body.
      assert(frames.contains((1, 3)) && frames.contains((0, 3)), s"the answer to the request after: $frames")
  }

  test("a frame whose writer is cancelled is cut short where the peer is given no time, and the connection given up") {
    Io.run(using backend):
      val (frames, left, reset) = halved(HttpServer.Settings(writeTimeout = null))
      assert(reset, "the connection is reset")
      assert(left > 0, s"half a frame was sent, and nothing after it: $frames")
      assert(!frames.exists(_(1) == 3), s"nothing more was said over it: $frames")
  }

  test("a request that its client gives up is no longer answered, and no more are answered at once than may be") {
    Io.run(using backend):
      Scope:
        val started = java.util.concurrent.atomic.AtomicInteger(0)
        val ended = java.util.concurrent.atomic.AtomicInteger(0)
        val most = java.util.concurrent.atomic.AtomicInteger(0)
        val long: HttpHandler = HttpHandler: request =>
          val now = started.incrementAndGet() - ended.get()
          most.accumulateAndGet(now, math.max(_, _))
          try summon[AsyncOperations].sleep(3000)
          finally ended.incrementAndGet()
          HttpResponse(200, Nil, HttpBody.text("at last"))
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val serving = Future(HttpServer.serve(listener, long))
        val port = listener.address.asInstanceOf[IpSocketAddress].port
        val encoder = new Hpack.Encoder
        def asked(stream: Int) = frame(
          1,
          0x5,
          stream,
          encoder.encode(
            Seq(
              Header(":method", "GET"),
              Header(":scheme", "http"),
              Header(":authority", s"localhost:$port"),
              Header(":path", "/")
            )
          )
        )
        def dropped(stream: Int) = frame(3, 0, stream, Array[Byte](0, 0, 0, 8))
        // Each asked and given up at once, as many as a server answers at a time three times over: and then asked
        // whether it is there, which it answers when it has read them all.
        val streams = (0 until 300).map(n => 2 * n + 1)
        val began = System.nanoTime()
        val (answered, left) = sent(port, streams.flatMap(n => Seq(asked(n), dropped(n))) :+ ping, 1)
        assertEquals((answered, left), (1, None))
        summon[AsyncOperations].sleep(300)
        val took = (System.nanoTime() - began).nanos
        assert(took < 2.seconds, s"it took $took")
        assertEquals(ended.get(), started.get(), "those begun, of requests that were given up, are all stopped")
        assert(most.get() <= 100, s"${most.get()} were answered at once")
        serving.cancel()
  }

  test("a client that makes no room for more of a response has that request given up, and the connection goes on") {
    Io.run(using backend):
      serving(settings = HttpServer.Settings(writeTimeout = 200.millis)) { (authority, _) =>
        val port = authority.substring(authority.indexOf(':') + 1).toInt
        val encoder = new Hpack.Encoder
        val asked = frame(
          1,
          0x5,
          1,
          encoder.encode(
            Seq(
              Header(":method", "GET"),
              Header(":scheme", "http"),
              Header(":authority", authority),
              Header(":path", "/ticks")
            )
          )
        )
        // Room for ten bytes of each stream, and never more: the stream is given up, and the server does not leave.
        val little = Array[Byte](0, 4, 0, 0, 0, 10)
        val began = System.nanoTime()
        val all = heard(port, Seq(asked), little)(_.resets.nonEmpty)
        val took = (System.nanoTime() - began).nanos
        assertEquals(all.resets.map(_(0)), Seq(1), s"$all")
        assertEquals(all.left, None)
        assert(took >= 150.millis && took < 5.seconds, s"given up after $took")
      }
  }

  test("a response its client stops reading is given up, and the connection answers the requests after it") {
    Io.run(using backend):
      serving(settings = HttpServer.Settings(writeTimeout = 200.millis)) { (authority, _) =>
        val client = HttpClient(settings = direct)
        def get(target: String) = HttpRequest("GET", "http", authority, target, Nil, HttpBody.Empty)
        Scope:
          // Its head is taken, and none of its body: more of that than a stream has room for unread.
          val large = client.send(get("/large"))
          assertEquals(large.status, 200)
          // Others are asked and read meanwhile, over the same connection, which is how it is read at all.
          assertEquals(text(client, get("/slow")), "at last")
          assertEquals(text(client, get("/slow")), "at last")
          val rest = scala.util.Try(Http1.all(large.body))
          assert(rest.failed.toOption.exists(_.isInstanceOf[java.io.IOException]), s"what was left unread: $rest")
        assertEquals(text(client, get("/hello")), "hello")
        assertEquals(client.opened, 1)
      }
  }

  test("a server that is asked to stop answers what it was asked, and takes no more") {
    Io.run(using backend):
      val shutdown = CancelSource()
      serving(shutdown = shutdown.signal) { (authority, served) =>
        val client = HttpClient(TlsFixtures.trusting, settings = direct.copy(responseTimeout = 300.millis))
        def get(target: String) = HttpRequest("GET", "http", authority, target, Nil, HttpBody.Empty)
        val hello = text(client, get("/hello"))
        assertEquals(hello, "hello")
        val slow = Future(text(client, get("/hello").copy(target = "/slower")))
        summon[AsyncOperations].sleep(100)
        val began = System.nanoTime()
        shutdown.cancel()
        assertEquals(slow.await, "at last")
        served.await
        val took = (System.nanoTime() - began).nanos
        assert(took < 2.seconds, s"the server took $took to stop")
        // The connection was said to be one to leave: the next request is over another, which is refused, the server
        // listening no more.
        val after = scala.util.Try(text(client, get("/hello")))
        assert(after.isFailure, s"a request after the stop: $after")
        assertEquals(client.opened, 1)
      }
  }

  test("a response that does not come in time is given up, and the connection goes on with the others") {
    Io.run(using backend):
      serving() { (authority, _) =>
        val client = HttpClient(TlsFixtures.trusting, settings = direct.copy(responseTimeout = 100.millis))
        def get(target: String) = HttpRequest("GET", "http", authority, target, Nil, HttpBody.Empty)
        val began = System.nanoTime()
        val late = scala.util.Try(text(client, get("/slow")))
        val took = (System.nanoTime() - began).nanos
        assert(late.failed.toOption.exists(_.isInstanceOf[java.util.concurrent.TimeoutException]), s"it was $late")
        assert(took >= 100.millis && took < 300.millis, s"it took $took")
        // One that is in time, begun while another waits that will not be.
        val slow = Future(scala.util.Try(text(client, get("/slow"))))
        val hello = text(client, get("/hello"))
        assertEquals(hello, "hello")
        val held1 = slow.await.isFailure
        assert(held1)
        val again = text(client, get("/hello"))
        assertEquals(again, "hello")
        assertEquals(client.opened, 1)
      }
  }

  test("a body longer than the server takes is refused, and the connection goes on") {
    Io.run(using backend):
      serving(settings = HttpServer.Settings(maxBody = 1000)) { (authority, _) =>
        val client = HttpClient(TlsFixtures.trusting, settings = direct)
        def post(target: String, body: HttpBody) = HttpRequest("POST", "http", authority, target, Nil, body)
        val said = Scope(client.send(post("/length", HttpBody.Bytes(new Array[Byte](5000)))).status)
        assertEquals(said, 413)
        val pieces = Stream(Bytes.wrap(new Array[Byte](600)), Bytes.wrap(new Array[Byte](600)))
        val unsaid = Scope(client.send(post("/length", HttpBody.Streamed(pieces))).status)
        assertEquals(unsaid, 413)
        val within = text(client, post("/length", HttpBody.Bytes(new Array[Byte](900))))
        assertEquals(within, "900")
        assertEquals(client.opened, 1)
      }
  }
