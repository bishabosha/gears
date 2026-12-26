package gears.async.http

import gears.async.Async
import gears.async.Future
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.SocketOption
import gears.async.io.SocketOptions
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp
import gears.async.tls.Tls
import gears.async.tls.TlsContext
import gears.async.tls.TlsFixtures

import java.io.IOException
import java.util.concurrent.TimeoutException
import scala.concurrent.duration.*

/** What a handler is told of the connection a request came over, and what becomes of a connection whose response fails
  * when part of it has been sent: over TCP on the loopback.
  */
class HttpConnectionSuite extends IoSuite:

  /** A body that is some bytes, and then fails. */
  private def failing: HttpBody =
    val some = ByteChunk.wrap(Array.fill[Byte](1000)('a'))
    HttpBody.Streamed(Stream(some, some) ++ Stream.evalSink(throw new IllegalStateException("no more of it")))

  private val handler: HttpHandler = HttpHandler: request =>
    request.target match
      case "/who" =>
        val connection = request.connection
        val peer = connection.peerAddress.asInstanceOf[IpSocketAddress]
        val local = connection.localAddress.asInstanceOf[IpSocketAddress]
        val tls = connection.tls.fold("plain") { tls =>
          s"${tls.version.take(3)} ${tls.cipher.nonEmpty} ${tls.protocol.getOrElse("-")} " +
            tls.clientCertificate.fold("none")(_.length.toString)
        }
        HttpResponse(
          200,
          Nil,
          HttpBody.text(s"${peer.address == IpAddress.IPv4Loopback} ${peer.port} ${local.port} $tls")
        )
      case "/version" => HttpResponse(200, Nil, HttpBody.text(request.connection.version))
      case "/half"    => HttpResponse(200, Nil, failing)
      case "/dated"   => HttpResponse(200, Seq(Header("Date", "then")), HttpBody.text("ok"))
      case _          => HttpResponse(200, Nil, HttpBody.text("ok"))

  private def serving[T](context: TlsContext | Null = null)(
      body: IpSocketAddress => (Scope, Async.Spawn) ?=> T
  )(using Io[backend.Interface], Async.Spawn): T = Scope:
    val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
    val tls = if context == null then null else Tls.server(context)
    val serving = Future(HttpServer.serve(listener, handler, tls))
    try body(listener.address.asInstanceOf[IpSocketAddress])
    finally serving.cancel()

  private def text(client: HttpClient, request: HttpRequest[HttpBody])(using Async): String = Scope:
    new String(Http1.all(client.send(request).body), "UTF-8")

  test("a handler is told where its request came from, and to, whichever version of HTTP it came by") {
    Io.run(using backend):
      serving() { address =>
        for settings <- Seq(HttpClient.Settings(), HttpClient.Settings(priorKnowledge = true)) do
          val client = HttpClient(settings = settings)
          val told = text(client, HttpRequest("GET", "http", s"localhost:${address.port}", "/who", Nil, HttpBody.Empty))
          val Array(loopback, from, to, tls) = told.split(" "): @unchecked
          assertEquals(loopback, "true", told)
          assert(from.toInt > 0 && from.toInt != address.port, told)
          assertEquals(to.toInt, address.port, told)
          assertEquals(tls, "plain", told)
          // And which version that was, which nothing of a connection that is not secured says but how it began.
          val version =
            text(client, HttpRequest("GET", "http", s"localhost:${address.port}", "/version", Nil, HttpBody.Empty))
          assertEquals(version, if settings.priorKnowledge then "HTTP/2" else "HTTP/1.1")
      }
  }

  test(
    "a handler is told how its request's connection is secured, and has the client's certificate if one was asked for"
  ) {
    Io.run(using backend):
      def told(server: TlsContext, client: TlsContext): String =
        serving(server) { address =>
          val http = HttpClient(client)
          val all = text(http, HttpRequest("GET", "https", s"localhost:${address.port}", "/who", Nil, HttpBody.Empty))
          all.split(" ").drop(3).mkString(" ")
        }
      // A server that names no protocols is spoken to in HTTP/1.1, and has agreed on none.
      assertEquals(told(TlsFixtures.localhost, TlsFixtures.trusting), "TLS true - none")
      assertEquals(told(TlsFixtures.localhost.protocols("h2", "http/1.1"), TlsFixtures.trusting), "TLS true h2 none")
      val certified = told(
        TlsFixtures.serverTrustingClients.protocols("h2", "http/1.1").requiringClientCertificate,
        TlsFixtures.clientWithCertificate
      )
      val Array(version, cipher, protocol, certificate) = certified.split(" "): @unchecked
      assertEquals((version, cipher, protocol), ("TLS", "true", "h2"), certified)
      assert(certificate.toInt > 100, certified)
  }

  test("a client's connections, and a server's, open with the socket options they were given") {
    Io.run(using backend):
      Scope:
        val io = summon[Io[backend.Interface]]
        val probing = SocketOption.KeepAlive.On(idleSeconds = 30, intervalSeconds = 5, count = 3)
        def options(kind: SocketOption.Kind): SocketOptions =
          val quiet = SocketOptions.default.set(SocketOption.NoDelay, false)
          if io.ops.supports(SocketOption.KeepAlive, kind) then quiet.set(SocketOption.KeepAlive, probing) else quiet
        val listener =
          tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0), options = options(SocketOption.Kind.Listener))
        val serving = Future(HttpServer.serve(listener, handler))
        val port = listener.address.asInstanceOf[IpSocketAddress].port
        def get(scheme: String) = HttpRequest("GET", scheme, s"localhost:$port", "/whole", Nil, HttpBody.Empty)
        val client = HttpClient(settings = HttpClient.Settings(socket = options(SocketOption.Kind.Connection)))
        assertEquals(text(client, get("http")), "ok")
        // One that is not a connection's is not passed over: it fails whoever asks, secured or not.
        val wrong = HttpClient.Settings(socket = SocketOptions.default.set(SocketOption.ReusePort, true))
        for scheme <- Seq("http", "https") do
          val failed = scala.util.Try(text(HttpClient(TlsFixtures.trusting, settings = wrong), get(scheme)))
          assert(failed.failed.toOption.exists(_.isInstanceOf[IllegalArgumentException]), s"$scheme: $failed")
        serving.cancel()
  }

  test("a server that takes a connection and says nothing as it is secured is given up on in time") {
    Io.run(using backend):
      Scope:
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val silent = Future:
          Scope:
            val connection = listener.accept()
            while connection.readOrNull() != null do ()
        val port = listener.address.asInstanceOf[IpSocketAddress].port
        val client = HttpClient(TlsFixtures.trusting, settings = HttpClient.Settings(connectTimeout = 200.millis))
        val began = System.nanoTime()
        val asked =
          scala.util.Try(text(client, HttpRequest("GET", "https", s"localhost:$port", "/", Nil, HttpBody.Empty)))
        val took = (System.nanoTime() - began).nanos
        assert(asked.failed.toOption.exists(_.isInstanceOf[TimeoutException]), s"of a silent server: $asked")
        assert(took >= 150.millis && took < 3.seconds, s"given up after $took")
        silent.cancel()
  }

  /** `under`, which takes nothing once it is `stuck`: a write waits for ever, or is over at once where it is given no
    * more than the 2 s that the end of a connection is.
    */
  private final class Stuck(under: Connection) extends Connection:
    @volatile var stuck = false
    val waits = Future.Promise[Unit]()
    val gone = Future.Promise[Unit]()
    @volatile private var limit: FiniteDuration | Null = null
    def readOrNull()(using Async): Chunk[Byte] | Null = under.readOrNull()
    def write(bytes: Chunk[Byte])(using Async): Unit =
      val allowed = limit
      if !stuck then under.write(bytes)
      else if allowed != null && allowed <= 2.seconds then throw new TimeoutException(s"nothing taken within $allowed")
      else
        waits.complete(scala.util.Success(()))
        gone.asFuture.await
        throw new IOException("gone")
    def endOfOutput()(using Async): Unit = under.endOfOutput()
    def abandon(): Unit = ()
    @volatile var cut = false
    def reset(): Unit = cut = true
    def localAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = under.localAddress
    def peerAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = under.peerAddress
    def readWithin(limit: FiniteDuration | Null): Unit = ()
    def readUntil(nanoTime: Long): Unit = ()
    def writeWithin(limit: FiniteDuration | Null): Unit = this.limit = limit
    override private[async] def writeLimit: FiniteDuration | Null = limit

  test("a server that is stopped as it answers does not wait `writeTimeout` for a secured client that takes nothing") {
    Io.run(using backend):
      Scope:
        val (near, far) = pair()
        val server = Tls.server(TlsFixtures.localhost)
        val stuck = new Stuck(far)
        val handler = HttpHandler: _ =>
          stuck.stuck = true
          HttpResponse(200, Nil, HttpBody.text("not taken"))
        val serving = Future(Scope(HttpServer.serveConnection(server.secure(stuck), secure = true, handler)))
        val asking = Future(Scope:
          val connection = Tls.client(TlsFixtures.trusting).secure(near, "localhost")
          connection.write(ByteChunk.wrap("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n".getBytes("UTF-8")))
          connection.readOrNull(): Unit)
        stuck.waits.asFuture.await
        serving.cancel()
        val until = System.nanoTime() + 5.seconds.toNanos
        while serving.poll().isEmpty && System.nanoTime() < until do summon[gears.async.AsyncOperations].sleep(1)
        val over = serving.poll().nonEmpty
        stuck.gone.complete(scala.util.Success(())) // or this would wait for it
        asking.cancel()
        assert(over, "it is over")
  }

  test(
    "a server that is stopped as it answers over HTTP/2 does not wait `writeTimeout` for a client that takes nothing"
  ) {
    Io.run(using backend):
      val (near, far) = pair()
      val stuck = new Stuck(far)
      val handler = HttpHandler: _ =>
        stuck.stuck = true
        HttpResponse(200, Nil, HttpBody.text("not taken"))
      val serving = Future(HttpServer.serveConnection(stuck, secure = false, handler))
      val client = new Http2(near, client = true, Chunk.empty, 64 * 1024)
      val asking =
        Future(client.exchange(HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty)).status)
      stuck.waits.asFuture.await
      serving.cancel()
      val until = System.nanoTime() + 5.seconds.toNanos
      while serving.poll().isEmpty && System.nanoTime() < until do summon[gears.async.AsyncOperations].sleep(1)
      val over = serving.poll().nonEmpty
      stuck.gone.complete(scala.util.Success(())) // or this would wait for it
      asking.cancel()
      assert(over, "it is over")
      assert(stuck.cut, "the client is told that it was cut")
  }

  // Over a connection of the socket's own, over one that was opened to find out what the server speaks, and over one
  // that is known to speak HTTP/2, whose settings are waited for first.
  for over <- List("HTTP/1.1", "a secured connection", "HTTP/2") do
    test(s"a server that does not answer a request for a web socket is given up on in time, over $over") {
      Io.run(using backend):
        Scope:
          val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
          val secured = over == "a secured connection"
          val silent = Future:
            Scope:
              val tls = Tls.server(TlsFixtures.localhost)
              val accepted = listener.accept()
              val connection = if secured then tls.secure(accepted) else accepted
              while connection.readOrNull() != null do ()
          val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
          val settings = HttpClient.Settings(responseTimeout = 200.millis, priorKnowledge = over == "HTTP/2")
          val client = HttpClient(TlsFixtures.trusting, settings = settings)
          val asking =
            Future(Scope(WebSocket.connect(client, s"${if secured then "wss" else "ws"}://$authority/"): Unit))
          val until = System.nanoTime() + 5.seconds.toNanos
          while asking.poll().isEmpty && System.nanoTime() < until do summon[gears.async.AsyncOperations].sleep(1)
          val outcome = asking.poll()
          asking.cancel()
          silent.cancel()
          val late = outcome.exists(_.failed.toOption.exists(_.isInstanceOf[TimeoutException]))
          assert(late, s"what came of it: $outcome")
    }

  test("a web socket that was opened is waited on for longer than its server had to answer") {
    Io.run(using backend):
      Scope:
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val handler = HttpHandler(request =>
          WebSocket.accept(request.request) { socket =>
            summon[gears.async.AsyncOperations].sleep(500)
            socket.sendText("at last")
          }
        )
        val serving = Future(HttpServer.serve(listener, handler))
        val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
        val client = HttpClient(settings = HttpClient.Settings(responseTimeout = 200.millis))
        val said = Scope(WebSocket.connect(client, s"ws://$authority/").receive())
        serving.cancel()
        assertEquals(said, WebSocketMessage.Text("at last"))
  }

  test("a server that is secured a little at a time, for longer than a connection has, is given up on in time") {
    Io.run(using backend):
      serving(TlsFixtures.localhost) { address =>
        // Between the client and the server: what the client sends is passed on as it comes, and what the server
        // sends a byte at a time, each well within any time a single read would have.
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val between = Future:
          Scope:
            val client = listener.accept()
            val server = tcp.connect(address)
            val up = Future:
              var chunk = client.readOrNull()
              while chunk != null do
                server.write(chunk)
                chunk = client.readOrNull()
            try
              var chunk = server.readOrNull()
              while chunk != null do
                for byte <- chunk.toArray do
                  client.write(ByteChunk.wrap(Array(byte)))
                  summon[gears.async.AsyncOperations].sleep(20)
                chunk = server.readOrNull()
            catch case _: IOException => ()
            finally up.cancel()
        val port = listener.address.asInstanceOf[IpSocketAddress].port
        val client = HttpClient(TlsFixtures.trusting, settings = HttpClient.Settings(connectTimeout = 400.millis))
        val began = System.nanoTime()
        val asked =
          scala.util.Try(text(client, HttpRequest("GET", "https", s"localhost:$port", "/whole", Nil, HttpBody.Empty)))
        val took = (System.nanoTime() - began).nanos
        assert(asked.failed.toOption.exists(_.isInstanceOf[TimeoutException]), s"of a slow server: $asked")
        assert(took >= 350.millis && took < 3.seconds, s"given up after $took")
        between.cancel()
      }
  }

  test("a response says when it was made, unless its handler does, whichever version of HTTP it goes by") {
    assertEquals(HttpServer.date(784111777000L), "Sun, 06 Nov 1994 08:49:37 GMT")
    assertEquals(HttpServer.date(0L), "Thu, 01 Jan 1970 00:00:00 GMT")
    assertEquals(HttpServer.date(1709208000999L), "Thu, 29 Feb 2024 12:00:00 GMT")
    assertEquals(HttpServer.date(951782399000L), "Mon, 28 Feb 2000 23:59:59 GMT")
    assertEquals(HttpServer.date(4102444800000L), "Fri, 01 Jan 2100 00:00:00 GMT")
    Io.run(using backend):
      serving() { address =>
        for settings <- Seq(HttpClient.Settings(), HttpClient.Settings(priorKnowledge = true)) do
          val client = HttpClient(settings = settings)
          def dates(target: String): Seq[String] = Scope:
            val request = HttpRequest("GET", "http", s"localhost:${address.port}", target, Nil, HttpBody.Empty)
            val response = client.send(request)
            Http1.all(response.body)
            response.headers.filter(_.name.equalsIgnoreCase("Date")).map(_.value)
          val before = System.currentTimeMillis() / 1000 * 1000
          val made = dates("/whole")
          val after = System.currentTimeMillis()
          assertEquals(made.size, 1)
          val possible = (before to after by 1000L).map(HttpServer.date)
          assert(possible.contains(made.head), s"${made.head} is none of $possible")
          assertEquals(dates("/dated"), Seq("then"))
      }
  }

  private val piece = ByteChunk.wrap(Array.fill[Byte](64 * 1024)('a'))

  /** What `connection` has to its end, counted, and whether that was an end, a failure, or nothing more for long enough
    * to say that nothing is coming.
    */
  private def drained(connection: gears.async.streams.net.Connection)(using Async): (Long, String) =
    var read = 0L
    connection.readWithin(2.seconds)
    try
      var chunk = connection.readOrNull()
      while chunk != null do
        read += chunk.size
        chunk = connection.readOrNull()
      (read, "end")
    catch
      case _: IOException      => (read, "reset")
      case _: TimeoutException => (read, "silent")

  /** How `connection` ends, for one that reads it to its end, as `drained` has it: and, where nothing more came of it,
    * for one that then sends something. A reset is sent once, and one that its peer does not take is not sent again:
    * under many at once, as when the suites run beside each other, macOS has been seen to leave a client's socket as it
    * was, the server's gone (it limits how many it answers in a time). A client so left is told when it next sends, as
    * one is of any peer that went, and it is that reset that is then read.
    */
  private def ending(connection: gears.async.streams.net.Connection)(using
      Async,
      gears.async.AsyncOperations
  ): (Long, String) =
    val (read, how) = drained(connection)
    if how != "silent" then (read, how)
    else
      summon[gears.async.AsyncOperations].sleep(500)
      try connection.write(ByteChunk.wrap(Array[Byte]('x')))
      catch case _: IOException => ()
      (read, drained(connection)(1))

  test("a connection that takes nothing of a write in time fails the write, and is reset") {
    Io.run(using backend):
      Scope:
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val failed = Future.Promise[(Long, Throwable)]()
        val writing = Future:
          Scope:
            val connection = listener.accept()
            connection.writeWithin(200.millis)
            var written = 0L
            try
              while written < 1024L * 1024 * 1024 do
                connection.write(piece)
                written += piece.size
              failed.complete(scala.util.Success((written, new IllegalStateException("all of it was taken"))))
            catch case e: Throwable => failed.complete(scala.util.Success((written, e)))
        val client = tcp.connect(listener.address.asInstanceOf[IpSocketAddress])
        val began = System.nanoTime()
        val (written, how) = failed.asFuture.await
        val took = (System.nanoTime() - began).nanos
        assert(how.isInstanceOf[TimeoutException], s"after $written bytes: $how")
        assert(took >= 150.millis && took < 5.seconds, s"given up after $took")
        writing.awaitResult
        val (read, last) = ending(client)
        assertEquals(last, "reset", s"after $read bytes of $written")
  }

  test("a client that stops reading a response is given up on, and its connection reset") {
    Io.run(using backend):
      Scope:
        val ended = Future.Promise[scala.util.Try[Unit]]()
        val large: HttpHandler = HttpHandler: request =>
          val body = HttpBody.Streamed(Stream((1 to 16 * 1024)*).map(_ => piece))
          HttpResponse(200, Nil, HttpBody.Listened(body, result => ended.complete(scala.util.Success(result))))
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val settings = HttpServer.Settings(writeTimeout = 200.millis)
        val serving = Future(HttpServer.serve(listener, large, settings = settings))
        val client = tcp.connect(listener.address.asInstanceOf[IpSocketAddress])
        client.write(ByteChunk.wrap("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n".getBytes("UTF-8")))
        val began = System.nanoTime()
        val result = ended.asFuture.await
        val took = (System.nanoTime() - began).nanos
        assert(result.failed.toOption.exists(_.isInstanceOf[TimeoutException]), s"the response: $result")
        assert(took < 5.seconds, s"given up after $took")
        val (read, how) = ending(client)
        assertEquals(how, "reset", s"after $read bytes")
        serving.cancel()
  }

  test("a server that stops reading a request is given up on by its client, whichever version of HTTP it is sent by") {
    Io.run(using backend):
      Scope:
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        // One that takes each connection and reads nothing of it.
        val silent = Future:
          Scope:
            val first = listener.accept()
            val second = listener.accept()
            summon[gears.async.AsyncOperations].sleep(30000)
        val port = listener.address.asInstanceOf[IpSocketAddress].port
        for known <- Seq(false, true) do
          val settings = HttpClient.Settings(priorKnowledge = known, writeTimeout = 200.millis)
          val client = HttpClient(settings = settings)
          val body = HttpBody.Streamed(Stream((1 to 16 * 1024)*).map(_ => piece))
          val began = System.nanoTime()
          val asked = scala.util.Try(text(client, HttpRequest("POST", "http", s"localhost:$port", "/", Nil, body)))
          val took = (System.nanoTime() - began).nanos
          assert(asked.failed.toOption.exists(_.isInstanceOf[TimeoutException]), s"HTTP/2 $known: $asked")
          assert(took >= 150.millis && took < 5.seconds, s"HTTP/2 $known: given up after $took")
        silent.cancel()
  }

  test("a response that fails when part of it is sent has its connection reset, and is not read as one that ended") {
    Io.run(using backend):
      serving() { address =>
        // As HTTP/1.0 is spoken, where a body with no length ends with the connection: an end would be the body's.
        def asked(target: String): String = Scope:
          val connection = tcp.connect(address)
          connection.write(ByteChunk.wrap(s"GET $target HTTP/1.0\r\n\r\n".getBytes("UTF-8")))
          ending(connection)(1)
        assertEquals(asked("/whole"), "end")
        assertEquals(asked("/half"), "reset")
      }
  }

  test("a response that fails when part of it is sent, over HTTP/2, fails its reader, and the connection goes on") {
    Io.run(using backend):
      serving() { address =>
        val client = HttpClient(settings = HttpClient.Settings(priorKnowledge = true))
        def get(target: String) = HttpRequest("GET", "http", s"localhost:${address.port}", target, Nil, HttpBody.Empty)
        val half =
          try
            text(client, get("/half"))
            "read whole"
          catch case e: IOException => "failed"
        assertEquals(half, "failed")
        assertEquals(text(client, get("/whole")), "ok")
        assertEquals(client.opened, 1)
      }
  }
