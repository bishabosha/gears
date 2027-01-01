package gears.async.http.tapirserver

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.Future
import gears.async.http.Header
import gears.async.http.Http1
import gears.async.http.HttpBody
import gears.async.http.HttpClient
import gears.async.http.HttpException
import gears.async.http.HttpRequest
import gears.async.http.HttpResponse
import gears.async.http.HttpServer
import gears.async.http.IoSuite
import gears.async.http.Multipart
import gears.async.http.MultipartPart
import gears.async.http.ReceivedBody
import gears.async.http.ServerSentEvent
import gears.async.http.ServerSentEvents
import gears.async.http.WebSocket
import gears.async.http.WebSocketMessage.Text
import gears.async.http.direct.Direct
import gears.async.http.direct.GearsStreams
import gears.async.http.encoded
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.RegularFiles
import gears.async.io.testkit.HostFiles
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.tcp
import gears.async.tls.Tls
import gears.async.tls.TlsFixtures

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.util.Try

import sttp.model.StatusCode
import sttp.tapir.CodecFormat
import sttp.tapir.generic.auto.*
import sttp.tapir.server.ServerEndpoint
import sttp.ws.WebSocketFrame

/** Tapir's endpoints served by `GearsServer`, and asked by this module's own client, on every platform: tapir's own
  * suite for its servers (`http-tapir/server-tests`) is for the JVM alone.
  */
class GearsServerSuite extends IoSuite:
  import sttp.tapir.*

  private type Served = ServerEndpoint[GearsStreams & sttp.capabilities.WebSockets, Direct]

  private val hello: Served =
    endpoint.get
      .in("hello")
      .in(query[String]("name"))
      .out(stringBody)
      .serverLogicSuccess[Direct](name => s"hello, $name")

  /** The version of HTTP a request came by, as tapir is told it. */
  private val version: Served =
    endpoint.get.in("version").in(extractFromRequest(_.protocol)).out(stringBody).serverLogicSuccess[Direct](identity)

  private val failing: Served =
    endpoint.get.in("failing").out(stringBody).serverLogicSuccess[Direct](_ => throw new IllegalStateException("no"))

  private val refusing: Served =
    endpoint.get
      .in("refusing")
      .in(query[Int]("code"))
      .errorOut(statusCode)
      .errorOut(stringBody)
      .out(stringBody)
      .serverLogic[Direct](code =>
        if code == 200 then Right("fine") else Left((StatusCode(code), s"refused with $code"))
      )

  private val events: Served =
    endpoint.get
      .in("events")
      .in(query[Int]("count"))
      .out(streamTextBody(GearsStreams)(CodecFormat.TextEventStream(), Some(UTF_8)))
      .serverLogicSuccess[Direct] { count =>
        Stream((1 to count)*).map(n => ServerSentEvents.encoded(ServerSentEvent(s"event $n", id = Some(n.toString))))
      }

  /** A stream that is made as it is sent, a part at a time, with a wait between. */
  private val ticking: Served =
    endpoint.get
      .in("ticking")
      .out(streamBinaryBody(GearsStreams)(CodecFormat.OctetStream()))
      .serverLogicSuccess[Direct] { _ =>
        Stream((1 to 5)*).map { n =>
          Async.group(Future(()).await)
          Bytes.wrap(s"tick $n\n".getBytes(UTF_8)): Bytes
        }
      }

  private val reversing: Served =
    endpoint.get
      .in("reversing")
      .out(webSocketBody[String, CodecFormat.TextPlain, String, CodecFormat.TextPlain](GearsStreams))
      .serverLogicSuccess[Direct](_ => (received: Stream[String]) => received.map(_.reverse))

  /** One that reads the closing too, and closes when it is told to. */
  private val counting: Served =
    endpoint.get
      .in("counting")
      .out(webSocketBody[Option[Int], CodecFormat.TextPlain, Option[String], CodecFormat.TextPlain](GearsStreams))
      .serverLogicSuccess[Direct] { _ => (received: Stream[Option[Int]]) =>
        var sum = 0
        received.map {
          case Some(0) => None // which is the closing, as this end sends it
          case Some(n) =>
            sum += n
            Some(s"so far $sum")
          case None => Some(s"closed at $sum") // the closing, as it was received
        }
      }

  /** One that sends without being sent anything, reads nothing of what it is given, and is pinged often. */
  private val pushed = AtomicInteger()
  private def pushing(using AsyncOperations): Served =
    endpoint.get
      .in("pushing")
      .out(
        webSocketBody[String, CodecFormat.TextPlain, String, CodecFormat.TextPlain](GearsStreams)
          .autoPing(Some((20.millis, WebSocketFrame.Ping("hi".getBytes(UTF_8)))))
      )
      .serverLogicSuccess[Direct] { _ => (_: Stream[String]) =>
        var n = 0
        Stream.untilNull[String]:
          AsyncOperations.sleep(10)
          n += 1
          pushed.incrementAndGet()
          s"push $n"
      }

  /** One that asks to be given pings, and answers them itself: with text, that says what the ping carried. */
  private val ponging: Served =
    endpoint.get
      .in("ponging")
      .out(webSocketBodyRaw(GearsStreams).autoPongOnPing(false))
      .serverLogicSuccess[Direct](_ =>
        (received: Stream[sttp.ws.WebSocketFrame]) =>
          received.map[sttp.ws.WebSocketFrame] {
            case sttp.ws.WebSocketFrame.Ping(payload) => sttp.ws.WebSocketFrame.text(s"ping ${new String(payload)}")
            case other                                => other
          }
      )

  /** The parts it is sent, as they come, sent back with their names in capitals and what they carry turned round. */
  private val turning: Served =
    endpoint.post
      .in("turning")
      .in(multipartBody)
      .out(multipartBody)
      .serverLogicSuccess[Direct] { parts =>
        parts.map(part => part.copy(name = part.name.toUpperCase, body = part.body.reverse))
      }

  /** Parts read as what they are, by their names: text, a number, and bytes. */
  private val filed: Served =
    endpoint.post
      .in("filed")
      .in(multipartBody[GearsServerSuite.Filed])
      .out(stringBody)
      .serverLogicSuccess[Direct](filed => s"${filed.title} ${filed.count} ${filed.data.length}")

  private val whoami: Served =
    endpoint.get
      .in("whoami")
      .in(GearsServer.connection)
      .out(stringBody)
      .serverLogicSuccess[Direct] { connection =>
        val peer = connection.peerAddress.asInstanceOf[IpSocketAddress]
        val local = connection.localAddress.asInstanceOf[IpSocketAddress]
        val secured = connection.tls.map(tls => s"${tls.protocol.getOrElse("-")} ${tls.clientCertificate.isDefined}")
        s"${peer.address == IpAddress.IPv4Loopback} ${peer.port > 0} ${local.port} ${secured.getOrElse("plain")}"
      }

  /** What it was sent, and what trailed it, each as what trails the answer. */
  private val trailed: Served =
    endpoint.post
      .in("trailed")
      .in(streamBinaryBody(GearsStreams)(CodecFormat.OctetStream()))
      .in(GearsServer.requestTrailers)
      .in(GearsServer.responseTrailers)
      .out(streamBinaryBody(GearsStreams)(CodecFormat.OctetStream()))
      .serverLogicSuccess[Direct] { (body, received, sent) =>
        val before = received().size
        var read = 0
        // Said now, and worked out once the body has gone: by then the request's has been read, with what trailed it.
        sent.set(
          Seq(Header("X-Read", read.toString), Header("X-Before", before.toString)) ++
            received().map(header => Header("X-Was-" + header.name, header.value))
        )
        body.map { chunk =>
          read += chunk.size
          chunk
        }
      }

  /** A file the suite has made, for the endpoints that send one. */
  @volatile private var kept: TapirFile | Null = null

  /** What a file it is sent has in it: how much, and the sum of it. */
  private def stored(using Io[RegularFiles], StreamApp.IoSupport): Served =
    endpoint.post
      .in("stored")
      .in(fileBody)
      .out(stringBody)
      .serverLogicSuccess[Direct] { file =>
        val bytes = PlatformFiles.all(file)
        s"${bytes.length} ${bytes.map(_ & 0xff).sum}"
      }

  /** The file the suite keeps, whole. */
  private val fetched: Served =
    endpoint.get.in("fetched").out(fileBody).serverLogicSuccess[Direct](_ => kept.nn)

  /** Four bytes of the file the suite keeps: the third to the sixth. */
  private val ranged: Served =
    endpoint.get
      .in("ranged")
      .out(fileRangeBody)
      .serverLogicSuccess[Direct](_ => FileRange(kept.nn, Some(RangeValue(Some(2), Some(5), 70000))))

  /** A form with a file in it, sent back with the file as it came and its title in capitals. */
  private val uploaded: Served =
    endpoint.post
      .in("uploaded")
      .in(multipartBody[GearsServerSuite.Upload])
      .out(multipartBody[GearsServerSuite.Upload])
      .serverLogicSuccess[Direct](upload => upload.copy(title = upload.title.toUpperCase))

  private def endpoints(using AsyncOperations, Io[RegularFiles], StreamApp.IoSupport) =
    List(
      stored,
      fetched,
      ranged,
      uploaded,
      hello,
      version,
      failing,
      refusing,
      events,
      ticking,
      reversing,
      counting,
      pushing,
      ponging,
      turning,
      filed,
      whoami,
      trailed
    )

  /** The endpoints served, plainly or secured, and where: `body` is given the port. */
  private def serving[T](secure: Boolean = false)(body: Int => (Scope, Async.Spawn) ?=> T)(using
      Io[backend.Interface],
      Async.Spawn
  ): T = Scope:
    val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
    val tls = if secure then Tls.server(TlsFixtures.localhost.protocols("h2", "http/1.1")) else null
    val served = Future(HttpServer.serve(listener, GearsServer.handler(endpoints), tls))
    try body(listener.address.asInstanceOf[IpSocketAddress].port)
    finally served.cancel()

  private def get(client: HttpClient, scheme: String, port: Int, target: String)(using
      Scope,
      Async
  ): HttpResponse[ReceivedBody] =
    client.send(HttpRequest("GET", scheme, s"localhost:$port", target, Nil, HttpBody.Empty))

  private def text(body: ReceivedBody)(using Async): String = new String(Http1.all(body), UTF_8)

  private def named(headers: Seq[Header]): Seq[(String, String)] =
    headers.map(header => (header.name.toLowerCase, header.value))

  private val second = HttpClient.Settings(priorKnowledge = true)

  test("an endpoint is answered over HTTP/1.1 and over HTTP/2, and is told which") {
    Io.run(using backend):
      serving() { port =>
        for settings <- Seq(HttpClient.Settings(), second) do
          val client = HttpClient(settings = settings)
          val greetings = (1 to 4).map(n => Future(Scope(text(get(client, "http", port, s"/hello?name=$n").body))))
          assertEquals(greetings.map(_.await), (1 to 4).map(n => s"hello, $n"))
        // At once over HTTP/2 they are one connection's.
        val client = HttpClient(settings = second)
        (1 to 4).map(n => Future(Scope(text(get(client, "http", port, s"/hello?name=$n").body)))).foreach(_.await)
        assertEquals(client.opened, 1)
        // Which it was is the connection's to say, secured or not.
        assertEquals(Scope(text(get(HttpClient(), "http", port, "/version").body)), "HTTP/1.1")
        assertEquals(Scope(text(get(client, "http", port, "/version").body)), "HTTP/2")
      }
      serving(secure = true) { port =>
        val agreed = HttpClient(TlsFixtures.trusting)
        assertEquals(Scope(text(get(agreed, "https", port, "/version").body)), "HTTP/2")
        val first = HttpClient(TlsFixtures.trusting, settings = HttpClient.Settings(http2 = false))
        assertEquals(Scope(text(get(first, "https", port, "/version").body)), "HTTP/1.1")
      }
  }

  test(
    "what goes wrong is answered as tapir answers it: a failure, a refusal, what cannot be read, and nothing there"
  ) {
    Io.run(using backend):
      serving() { port =>
        for settings <- Seq(HttpClient.Settings(), second) do
          val client = HttpClient(settings = settings)
          def asked(target: String): (Int, String) = Scope:
            val response = get(client, "http", port, target)
            (response.status, text(response.body))
          // Logic that throws is a failure of the server's, and says nothing of what it was.
          val (failed, said) = asked("/failing")
          assertEquals(failed, 500)
          assert(!said.contains("no"), said)
          assertEquals(asked("/refusing?code=200"), (200, "fine"))
          assertEquals(asked("/refusing?code=409"), (409, "refused with 409"))
          assertEquals(asked("/refusing?code=503"), (503, "refused with 503"))
          // What an endpoint cannot read of a request is the request's fault.
          assertEquals(asked("/refusing?code=many")(0), 400)
          assertEquals(asked("/hello")(0), 400)
          // What no endpoint has a path for is not there, whatever the methods of those there are.
          assertEquals(asked("/nowhere")(0), 404)
          // And the server goes on.
          assertEquals(asked("/hello?name=after"), (200, "hello, after"))
      }
  }

  test("a body that is a stream is sent as it is made: events, and parts with waits between") {
    Io.run(using backend):
      serving() { port =>
        for settings <- Seq(HttpClient.Settings(), second) do
          val client = HttpClient(settings = settings)
          Scope:
            val response = get(client, "http", port, "/events?count=3")
            assertEquals(response.header("Content-Type").map(_.takeWhile(_ != ';')), Some("text/event-stream"))
            val read = ServerSentEvents.events(response).runToList
            assertEquals(
              read.map(event => (event.data, event.id)),
              (1 to 3).toList.map(n => (s"event $n", Some(s"$n")))
            )
          assertEquals(
            Scope(text(get(client, "http", port, "/ticking").body)),
            (1 to 5).map(n => s"tick $n\n").mkString
          )
      }
  }

  test("an endpoint that is a web socket is served as one: messages each way, and its end") {
    Io.run(using backend):
      for secure <- Seq(false, true) do
        serving(secure) { port =>
          // Secured, the connection speaks HTTP/2 and the socket is a stream of it; plain, it is a connection of its own.
          val client = HttpClient(TlsFixtures.trusting)
          val at = s"${if secure then "wss" else "ws"}://localhost:$port"
          Scope:
            val socket = WebSocket.connect(client, s"$at/reversing")
            for word <- Seq("abc", "héllo", "x" * 70000) do
              socket.sendText(word)
              assertEquals(socket.receive(), Text(word.reverse))
            socket.close(1000, "done")
            assertEquals(socket.receive(), null)
          // What is not a request for a socket is told so, and the server goes on.
          val scheme = if secure then "https" else "http"
          Scope:
            assertEquals(get(client, scheme, port, "/reversing").status, 400)
          assertEquals(Scope(text(get(client, scheme, port, "/hello?name=after").body)), "hello, after")
          if secure then assertEquals(client.opened, 1)
        }
  }

  test("a web socket's endpoint ends it by what it sends, is given its closing, and closes on what it cannot read") {
    Io.run(using backend):
      serving() { port =>
        val client = HttpClient()
        val at = s"ws://localhost:$port/counting"
        // The endpoint closes: `None` of what it sends is the closing.
        Scope:
          val socket = WebSocket.connect(client, at)
          socket.sendText("2")
          assertEquals(socket.receive(), Text("so far 2"))
          socket.sendText("40")
          assertEquals(socket.receive(), Text("so far 42"))
          socket.sendText("0")
          assertEquals(socket.receive(), null)
          assert(socket.closedWith.isDefined, "the endpoint closed it")
        // The client closes: the endpoint is given that as the last it receives, and what it says to that is sent.
        Scope:
          val socket = WebSocket.connect(client, at)
          socket.sendText("7")
          assertEquals(socket.receive(), Text("so far 7"))
          socket.close(1000, "enough")
          assertEquals(socket.receive(), Text("closed at 7"))
          assertEquals(socket.receive(), null)
        // What is not a number is not a message of this endpoint's: the socket is closed for it.
        Scope:
          val socket = WebSocket.connect(client, at)
          socket.sendText("seven")
          assertEquals(socket.receive(), null)
          assertEquals(socket.closedWith.map(_(0)), Some(1007))
        // And the server goes on.
        assertEquals(Scope(text(get(client, "http", port, "/hello?name=after").body)), "hello, after")
      }
  }

  test("a web socket is read, pinged and stopped whether or not its endpoint reads what it is sent") {
    Io.run(using backend):
      serving() { port =>
        // Asked for by hand, to see the frames themselves: the socket of this module answers a ping and says nothing.
        Scope:
          val connection = tcp.connect(IpSocketAddress(IpAddress.IPv4Loopback, port))
          val asking = s"GET /pushing HTTP/1.1\r\nHost: localhost:$port\r\nUpgrade: websocket\r\n" +
            "Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
          connection.write(Bytes.wrap(asking.getBytes(UTF_8)))
          val seen = new java.io.ByteArrayOutputStream
          def has(what: String): Boolean = new String(seen.toByteArray, "ISO-8859-1").contains(what)
          // A ping of the endpoint's (0x89, two bytes, "hi"), the answer to this end's (0x8a, "yo"), and what is pushed.
          val ping = "\u0089\u0002hi"
          val pong = "\u008a\u0002yo"
          var asked = false
          while !(has(ping) && has(pong) && has("push 3")) do
            val bytes = connection.readOrNull()
            assert(bytes != null, s"the connection ended after ${seen.size} bytes")
            seen.write(bytes.toArray)
            if !asked && has("\r\n\r\n") then
              asked = true
              // This end's ping, masked with zeros as a client's frames must be masked.
              connection.write(Bytes.wrap(Array[Byte](0x89.toByte, 0x82.toByte, 0, 0, 0, 0, 'y', 'o')))
        // The other end closes: the endpoint's stream, which has no end of its own, is stopped.
        val client = HttpClient()
        Scope:
          val socket = WebSocket.connect(client, s"ws://localhost:$port/pushing")
          assertEquals(socket.receive(), Text("push 1"))
          socket.close(1000, "enough")
          while socket.receive() != null do ()
        AsyncOperations.sleep(100)
        val after = pushed.get
        AsyncOperations.sleep(100)
        assertEquals(pushed.get, after)
        // An endpoint that asks for the pings is given them, and they are not answered for it.
        Scope:
          val socket = WebSocket.connect(client, s"ws://localhost:$port/ponging")
          socket.ping("yo".getBytes(UTF_8))
          val told = socket.receive()
          assertEquals(told, Text("ping yo"))
          socket.close()
          while socket.receive() != null do ()
        assertEquals(Scope(text(get(client, "http", port, "/hello?name=after").body)), "hello, after")
      }
  }

  /** A server of the one web socket, and a client's end of it. */
  private def socketOf[T](
      pipe: Stream[String] => Stream[String],
      settings: HttpServer.Settings = HttpServer.Settings()
  )(body: WebSocket => Async.Spawn ?=> T)(using Io[backend.Interface], Async.Spawn): T = Scope:
    val piped = endpoint.get
      .in("piped")
      .out(webSocketBody[String, CodecFormat.TextPlain, String, CodecFormat.TextPlain](GearsStreams))
      .gearsLogicSuccess(_ => pipe)
    val binding = GearsServer().port(0).settings(settings).addEndpoint(piped).start()
    Scope(body(WebSocket.connect(HttpClient(), s"ws://localhost:${binding.port}/piped")))

  test("what a web socket is sent before it is closed is answered before the closing is") {
    Io.run(using backend):
      val told = Future.Promise[Unit]()
      // The endpoint has not answered when the client closes: it is told to only after that has come.
      val slow: Stream[String] => Stream[String] = _.map { word =>
        told.asFuture.await
        word.reverse
      }
      socketOf(slow) { socket =>
        socket.sendText("abc")
        socket.close(1000, "enough")
        val answers = Future(List(socket.receive(), socket.receive()))
        AsyncOperations.sleep(200)
        told.complete(scala.util.Success(()))
        assertEquals(answers.await, List(Text("cba"), null))
        assertEquals(socket.closedWith, Some((1000, "enough")))
      }
  }

  test("a web socket that is closed waits for no more than the answers to what it was sent") {
    Io.run(using backend):
      def closed(socket: WebSocket)(using Async): Long =
        val start = System.nanoTime()
        socket.close()
        while socket.receive() != null do ()
        (System.nanoTime() - start) / 1_000_000
      // An endpoint that has read all it was sent, and goes on sending: it is stopped at once.
      val ticking: Stream[String] => Stream[String] =
        asked => Stream.merge(Stream.ticks(5.millis).map(_ => "tick"), asked.filter(_ => false))
      val stopped = socketOf(ticking) { socket =>
        socket.sendText("abc")
        assertEquals(socket.receive(), Text("tick"))
        closed(socket)
      }
      assert(stopped < 10_000, s"closed after $stopped ms")
      // One that asks to be given the closing and reads nothing, so that it is never given it.
      val deaf = Scope:
        val piped = endpoint.get
          .in("piped")
          .out(webSocketBodyRaw(GearsStreams))
          .gearsLogicSuccess(_ => _ => Stream.ticks(5.millis).map(_ => sttp.ws.WebSocketFrame.text("tick")))
        val binding = GearsServer().port(0).addEndpoint(piped).start()
        closed(WebSocket.connect(HttpClient(), s"ws://localhost:${binding.port}/piped"))
      assert(deaf < 10_000, s"closed after $deaf ms")
      // One that never answers: for as long as a write may take.
      val stuck: Stream[String] => Stream[String] = _.map { _ =>
        Future.Promise[String]().asFuture.await
      }
      val waited = socketOf(stuck, HttpServer.Settings(writeTimeout = 200.millis)) { socket =>
        socket.sendText("abc")
        closed(socket)
      }
      assert(waited < 10_000, s"closed after $waited ms")
  }

  test("a body of several parts is read into its parts, and made of them") {
    Io.run(using backend):
      serving() { port =>
        for settings <- Seq(HttpClient.Settings(), second) do
          val client = HttpClient(settings = settings)
          def post(target: String, kind: String, body: Array[Byte]): (Int, Seq[Header], Array[Byte]) = Scope:
            val request = HttpRequest(
              "POST",
              "http",
              s"localhost:$port",
              target,
              Seq(Header("Content-Type", kind)),
              HttpBody.Bytes(body)
            )
            val response = client.send(request)
            (response.status, response.headers, Http1.all(response.body))
          // Bytes of every value, which are a part's whatever they are: line ends, and dashes, and most of the boundary.
          val every = Array.tabulate[Byte](600)(i => i.toByte) ++ "\r\n--xy\r\n--".getBytes(UTF_8)
          val sent = new java.io.ByteArrayOutputStream
          def line(line: String): Unit = sent.write((line + "\r\n").getBytes(UTF_8))
          line("what comes before the first part is passed over")
          line("--xyz")
          line("Content-Disposition: form-data; name=\"title\"")
          line("")
          line("héllo; there")
          line("--xyz")
          line("Content-Disposition: form-data; name=\"data\"; filename=\"a \\\"b\\\"; c.bin\"")
          line("Content-Type: application/octet-stream")
          line("")
          sent.write(every)
          line("")
          line("--xyz")
          line("Content-Disposition: form-data; name=\"count\"")
          line("")
          line("42")
          line("--xyz--")
          val (status, headers, body) = post("/turning", "multipart/form-data; boundary=xyz", sent.toByteArray)
          assertEquals(status, 200, new String(body, UTF_8))
          // What it made says what is between its parts, and is read back as them: in whatever order tapir has them.
          val kind = headers.find(_.name.equalsIgnoreCase("Content-Type")).map(_.value).getOrElse("")
          assert(kind.startsWith("multipart/form-data; boundary=gears-"), kind)
          val made = Multipart.parse(body, Multipart.boundary(kind).get)
          assertEquals(made.flatMap(_.name).toSet, Set("TITLE", "DATA", "COUNT"))
          def named(name: String) = made.find(_.name.contains(name)).get
          assert(java.util.Arrays.equals(named("TITLE").body, "héllo; there".getBytes(UTF_8).reverse))
          assertEquals(named("DATA").fileName, Some("a \"b\"; c.bin"))
          assertEquals(named("DATA").contentType, Some("application/octet-stream"))
          assert(java.util.Arrays.equals(named("DATA").body, every.reverse), "the bytes of a part")
          assertEquals(named("COUNT").text, "24")
          // Read as what an endpoint says its parts are.
          val (filed, _, said) = post("/filed", "multipart/form-data; boundary=\"xyz\"", sent.toByteArray)
          assertEquals((filed, new String(said, UTF_8)), (200, s"héllo; there 42 ${every.length}"))
          // What is not such a body, or lacks a part an endpoint needs, is the request's fault.
          assertEquals(post("/turning", "multipart/form-data", sent.toByteArray)(0), 400)
          assertEquals(post("/turning", "multipart/form-data; boundary=other", sent.toByteArray)(0), 400)
          val cut = sent.toByteArray.take(sent.size - 40)
          assertEquals(post("/turning", "multipart/form-data; boundary=xyz", cut)(0), 400)
          val one = "--xyz\r\nContent-Disposition: form-data; name=\"title\"\r\n\r\nalone\r\n--xyz--\r\n"
          assertEquals(post("/filed", "multipart/form-data; boundary=xyz", one.getBytes(UTF_8))(0), 400)
          assertEquals(Scope(text(get(client, "http", port, "/hello?name=after").body)), "hello, after")
      }
  }

  test("a file of the program's own is there for as long as its scope, and no two are the same") {
    Io.run(using backend):
      val support = summon[StreamApp.IoSupport]
      val (first, second) = Scope:
        val first = support.temporaryFile()
        val second = support.temporaryFile()
        assert(HostFiles.exists(first) && HostFiles.exists(second))
        (first, second)
      assertNotEquals(first, second)
      assert(!HostFiles.exists(first) && !HostFiles.exists(second), "removed with the scope")
  }

  test("a body that is a file is received as one and sent from one, whole or in part") {
    Io.run(using backend):
      Scope:
        // More than a read's worth, and of every value.
        val content = Array.tabulate[Byte](70000)(i => (i * 31 + i / 256).toByte)
        kept = PlatformFiles.received(Http1.bytes(content), Long.MaxValue)
        serving() { port =>
          for settings <- Seq(HttpClient.Settings(), second) do
            val client = HttpClient(settings = settings)
            def ask(method: String, target: String, kind: String, body: Array[Byte]) = Scope:
              val request = HttpRequest(
                method,
                "http",
                s"localhost:$port",
                target,
                if kind.isEmpty then Nil else Seq(Header("Content-Type", kind)),
                if body.isEmpty then HttpBody.Empty else HttpBody.Bytes(body)
              )
              val response = client.send(request)
              (response.status, response.headers, Http1.all(response.body))
            val (status, _, told) = ask("POST", "/stored", "application/octet-stream", content)
            assertEquals((status, new String(told, UTF_8)), (200, s"70000 ${content.map(_ & 0xff).sum}"))
            val (whole, headers, sent) = ask("GET", "/fetched", "", Array.emptyByteArray)
            assertEquals(whole, 200)
            assert(java.util.Arrays.equals(sent, content), s"the file whole: ${sent.length} bytes")
            assertEquals(Http1.header(headers, "Content-Type"), Some("application/octet-stream"))
            val (_, _, part) = ask("GET", "/ranged", "", Array.emptyByteArray)
            assert(java.util.Arrays.equals(part, content.slice(2, 6)), s"a part of the file: ${part.toSeq}")
            // A form with a file in it, each way.
            val (said, form) = Multipart.body(
              Seq(
                MultipartPart.text("title", "a file"),
                MultipartPart.form("data", content, Some("a.bin"), Some("application/octet-stream"))
              )
            )
            val bytes = form match
              case HttpBody.Bytes(bytes) => bytes
              case other                 => fail(s"not bytes: $other")
            val (formed, back, made) = ask("POST", "/uploaded", said.value, bytes)
            assertEquals(formed, 200, new String(made.take(300), UTF_8))
            val parts = Multipart.parse(made, Multipart.boundary(Http1.header(back, "Content-Type").get).get)
            assertEquals(parts.find(_.name.contains("title")).map(_.text), Some("A FILE"))
            val data = parts.find(_.name.contains("data")).get
            assert(java.util.Arrays.equals(data.body, content), s"the file of a form: ${data.body.length} bytes")
            assertEquals(Scope(text(get(client, "http", port, "/hello?name=after").body)), "hello, after")
        }
  }

  test("a server is said a thing at a time, started, and stopped") {
    Io.run(using backend):
      val described = GearsServer().port(0).addEndpoint(hello).addEndpoints(List(version))
      assertEquals((GearsServer().port, GearsServer().host), (8080, IpAddress.IPv4Loopback))
      // For as long as a scope, on a port of the system's, and over HTTP/2 where it is secured and its context says.
      val (plain, secured) = Scope:
        val plain = described.start()
        val secured = described.secured(TlsFixtures.localhost.protocols("h2", "http/1.1")).start()
        assert(plain.port != 0 && secured.port != 0 && plain.port != secured.port)
        val client = HttpClient(TlsFixtures.trusting)
        assertEquals(Scope(text(get(client, "http", plain.port, "/hello?name=one").body)), "hello, one")
        assertEquals(Scope(text(get(client, "https", secured.port, "/version").body)), "HTTP/2")
        // Stopped, it has stopped when that returns, and is not there to ask.
        plain.stop()
        val asked = Try(Scope(get(HttpClient(), "http", plain.port, "/hello?name=two").status))
        assert(asked.isFailure, asked)
        assertEquals(Scope(text(get(client, "https", secured.port, "/hello?name=three").body)), "hello, three")
        (plain, secured)
      // And the other with its scope.
      secured.join()
      // Served until what called it is cancelled, and told where it listens.
      val told = gears.async.Future.Promise[Int]()
      val serving = Future(described.startAndWait(binding => told.complete(scala.util.Success(binding.port))))
      val port = told.asFuture.awaitResult.get
      assertEquals(Scope(text(get(HttpClient(), "http", port, "/hello?name=four").body)), "hello, four")
      serving.cancel()
      serving.awaitResult
      val after = Try(Scope(get(HttpClient(), "http", port, "/hello?name=five").status))
      assert(after.isFailure, after)
      // A port that is taken fails where it is started.
      Scope:
        val first = described.start()
        val taken = Try(Scope(described.port(first.port).start().port))
        assert(taken.isFailure, taken)
  }

  test("a server told to compress does, both ways, and its streams and web sockets work as before") {
    Io.run(using backend):
      val echo: Served =
        endpoint.post.in("echo").in(stringBody).out(stringBody).serverLogicSuccess[Direct](identity)
      val described = GearsServer().port(0).addEndpoints(List(hello, echo, events, reversing))
      Scope:
        val plain = described.start()
        val pressed = described.compressed(minimum = 16).start()
        val long = "x" * 200
        // Asked with a client that neither asks for compression nor undoes it.
        val asIs = HttpClient(TlsFixtures.trusting, compressed = false)
        def coding(port: Int, target: String): Option[String] = Scope:
          val accepting = Seq(Header("Accept-Encoding", "gzip"))
          asIs
            .send(HttpRequest("GET", "http", s"localhost:$port", target, accepting, HttpBody.Empty))
            .header(
              "Content-Encoding"
            )
        assertEquals(coding(plain.port, s"/hello?name=$long"), None, "not asked to")
        assertEquals(coding(pressed.port, s"/hello?name=$long"), Some("gzip"))
        assertEquals(coding(pressed.port, "/hello?name=a"), None, "below the minimum")
        val unasked = Scope(get(asIs, "http", pressed.port, s"/hello?name=$long").header("Content-Encoding"))
        assertEquals(unasked, None, "a client that does not accept it")
        // A client that undoes it reads what the endpoint answered.
        val client = HttpClient(TlsFixtures.trusting)
        assertEquals(Scope(text(get(client, "http", pressed.port, s"/hello?name=$long").body)), s"hello, $long")
        // A request body sent compressed reaches the endpoint as it was.
        val sent = ("y" * 500).getBytes(UTF_8)
        val echoed = Scope:
          val headers = Seq(Header("Content-Encoding", "gzip"), Header("Content-Type", "text/plain"))
          val body = HttpBody.Bytes(encoded("gzip", sent))
          text(client.send(HttpRequest("POST", "http", s"localhost:${pressed.port}", "/echo", headers, body)).body)
        assertEquals(echoed, "y" * 500)
        // A stream is read as it was made, and a web socket is one.
        val read = Scope(ServerSentEvents.events(get(client, "http", pressed.port, "/events?count=3")).runToList)
        assertEquals(read.map(_.data), List("event 1", "event 2", "event 3"))
        // A web socket's messages are compressed for a client that offers to, and only by the server that was told.
        for (port, offering, both) <- List(
            (pressed.port, true, true),
            (pressed.port, false, false),
            (plain.port, true, false)
          )
        do
          Scope:
            val socket = WebSocket.connect(client, s"ws://localhost:$port/reversing", compress = offering)
            assertEquals(socket.compressed, both)
            for word <- Seq("abc", "ab" * 500) do
              socket.sendText(word)
              assertEquals(socket.receive(), Text(word.reverse))
            socket.close(1000, "done")
            assertEquals(socket.receive(), null)
  }

  test("an endpoint is told of the connection its request came over, and how it is secured") {
    Io.run(using backend):
      serving() { port =>
        for settings <- Seq(HttpClient.Settings(), second) do
          val client = HttpClient(settings = settings)
          assertEquals(Scope(text(get(client, "http", port, "/whoami").body)), s"true true $port plain")
      }
      serving(secure = true) { port =>
        val client = HttpClient(TlsFixtures.trusting)
        // Secured, HTTP/2 agreed on, and no certificate asked of the client.
        assertEquals(Scope(text(get(client, "https", port, "/whoami").body)), s"true true $port h2 false")
      }
  }

  test("what trails a request is read by an endpoint, and what an endpoint says trails its response") {
    Io.run(using backend):
      serving() { port =>
        for settings <- Seq(HttpClient.Settings(), second) do
          val client = HttpClient(settings = settings)
          val parts = Stream((1 to 3)*).map(n => Bytes.wrap(s"part $n\n".getBytes(UTF_8)): Bytes)
          val body = HttpBody.Trailed(HttpBody.Streamed(parts), () => Seq(Header("X-Check", "abc")))
          Scope:
            val response = client.send(HttpRequest("POST", "http", s"localhost:$port", "/trailed", Nil, body))
            assertEquals(response.body.trailers, Nil)
            assertEquals(text(response.body), "part 1\npart 2\npart 3\n")
            // None had come before the body was read, and what did come was read by the end of it.
            assertEquals(
              named(response.body.trailers).toSet,
              Set(("x-read", "21"), ("x-before", "0"), ("x-was-x-check", "abc"))
            )
          // An endpoint that says nothing of what trails its response has nothing trail it.
          Scope:
            val plain = get(client, "http", port, "/hello?name=plain")
            assertEquals(text(plain.body), "hello, plain")
            assertEquals(plain.body.trailers, Nil)
      }
  }

object GearsServerSuite:
  /** What an endpoint reads the parts of a body as. */
  final case class Filed(title: String, count: Int, data: Array[Byte])

  /** A form with a file in it. */
  final case class Upload(title: String, data: sttp.tapir.TapirFile)
