package gears.async.http

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.Future
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.streams.ByteChunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.tcp
import gears.async.tls.TlsFixtures

import java.io.IOException
import java.util.concurrent.TimeoutException
import scala.concurrent.duration.*

/** The connections a client keeps, and how long it waits: against a server over TCP on the loopback with the client's
  * own count of the connections it opened.
  */
class HttpClientPoolSuite extends IoSuite:

  private def handler(using AsyncOperations): HttpHandler = HttpHandler: request =>
    request.target match
      case "/hello"  => HttpResponse(200, Nil, HttpBody.text("hello"))
      case "/echo"   => HttpResponse(200, Nil, HttpBody.Bytes(Http1.all(request.body)))
      case "/stream" => HttpResponse(200, Nil, HttpBody.Streamed(request.body.reads))
      case "/ticks"  =>
        val line = ByteChunk.wrap("tick\n".getBytes("UTF-8"))
        HttpResponse(200, Nil, HttpBody.Streamed(Stream.ticks(5.millis).map(_ => line)))
      case "/slow" =>
        summon[AsyncOperations].sleep(1000)
        HttpResponse(200, Nil, HttpBody.text("at last"))
      case _ => HttpResponse(404)

  /** A server of `handler` for `body`, which is given where it is. */
  private def serving[T](settings: HttpServer.Settings = HttpServer.Settings())(
      body: String => (Scope, Async.Spawn) ?=> T
  )(using Io[backend.Interface], Async.Spawn): T = Scope:
    val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
    val serving = Future(HttpServer.serve(listener, handler, settings = settings))
    try body(s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}")
    finally serving.cancel()

  test("requests to one server go over one connection, one after another, each read to its end") {
    Io.run(using backend):
      serving() { authority =>
        def request(target: String, body: HttpBody = HttpBody.Empty) =
          HttpRequest(if body == HttpBody.Empty then "GET" else "POST", "http", authority, target, Nil, body)
        val client = HttpClient(TlsFixtures.trusting)
        def text(request: HttpRequest[HttpBody]): String = Scope:
          new String(Http1.all(client.send(request).body), "UTF-8")
        val began = System.nanoTime()
        for _ <- 1 to 5 do
          val hello = text(request("/hello"))
          assertEquals(hello, "hello")
        val echoed = text(request("/echo", HttpBody.text("a body")))
        assertEquals(echoed, "a body")
        val streamed = text(request("/stream", HttpBody.Streamed(Stream(ByteChunk.wrap("in pieces".getBytes)))))
        assertEquals(streamed, "in pieces")
        val missing = Scope(client.send(request("/nowhere")).status)
        assertEquals(missing, 404)
        assertEquals(client.opened, 1, "connections opened for requests one after another")
        // Two at once are over two, and both are kept.
        Scope:
          val one = client.send(request("/hello"))
          val two = client.send(request("/hello"))
          assertEquals(new String(Http1.all(two.body)) + new String(Http1.all(one.body)), "hellohello")
        assertEquals(client.opened, 2)
        for _ <- 1 to 4 do text(request("/hello"))
        assertEquals(client.opened, 2)
        // A body that was left is not waited for, and its connection is not one to use again.
        val left = System.nanoTime()
        val some = Scope:
          val body = client.send(request("/ticks")).body
          new String(body.readOrNull().nn.toArray, "UTF-8").take(4)
        assertEquals(some, "tick")
        assert((System.nanoTime() - left).nanos < 1.second, "a body that was left was waited for")
        for _ <- 1 to 3 do text(request("/hello"))
        assertEquals(client.opened, 2, "the other of the two still waited")
        Scope:
          val one = client.send(request("/hello"))
          val two = client.send(request("/hello"))
          assertEquals(new String(Http1.all(two.body)) + new String(Http1.all(one.body)), "hellohello")
        assertEquals(client.opened, 3, "the one that was left was used again")
        assert((System.nanoTime() - began).nanos < 5.seconds)
        // And a client that keeps none opens one for each.
        val single = HttpClient(TlsFixtures.trusting, settings = HttpClient.Settings(kept = 0))
        for _ <- 1 to 3 do
          val hello = Scope(new String(Http1.all(single.send(request("/hello")).body), "UTF-8"))
          assertEquals(hello, "hello")
        assertEquals(single.opened, 3)
      }
  }

  test("a connection that the server closed while it was kept is found out, and the request sent again if it can be") {
    Io.run(using backend):
      serving(HttpServer.Settings(idleTimeout = 150.millis)) { authority =>
        val client = HttpClient(TlsFixtures.trusting)
        def send(method: String, body: HttpBody = HttpBody.Empty): String = Scope:
          try new String(Http1.all(client.send(HttpRequest(method, "http", authority, "/echo", Nil, body)).body))
          catch case e: IOException => "failed"
        val first = send("GET")
        assertEquals(first, "")
        summon[Io[backend.Interface]].sleep(500)
        val again = send("PUT", HttpBody.text("put twice, if need be"))
        assertEquals(again, "put twice, if need be")
        assertEquals(client.opened, 2)
        // What may not be made twice fails, and the next is over a new connection.
        summon[Io[backend.Interface]].sleep(500)
        val once = send("POST", HttpBody.text("posted once"))
        assertEquals(once, "failed")
        val after = send("POST", HttpBody.text("posted"))
        assertEquals(after, "posted")
        assertEquals(client.opened, 3)
      }
  }

  test("a server that does not answer in time is given up on, and its connection not waited for") {
    Io.run(using backend):
      serving() { authority =>
        val client = HttpClient(TlsFixtures.trusting, settings = HttpClient.Settings(responseTimeout = 200.millis))
        val began = System.nanoTime()
        val outcome = Scope:
          try client.send(HttpRequest("GET", "http", authority, "/slow", Nil, HttpBody.Empty)).status.toString
          catch case e: TimeoutException => "gave up"
        val took = (System.nanoTime() - began).nanos
        assertEquals(outcome, "gave up")
        assert(took >= 150.millis && took < 900.millis, s"gave up after ${took.toMillis} ms")
        val hello = Scope:
          new String(Http1.all(client.send(HttpRequest("GET", "http", authority, "/hello", Nil, HttpBody.Empty)).body))
        assertEquals(hello, "hello")
      }
  }
