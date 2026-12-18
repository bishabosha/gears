package gears.async.http

import gears.async.Async
import gears.async.Future
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.tcp

/** The headers that come after a body, each way, over HTTP/1.1 and HTTP/2: between this module's client and its server,
  * over TCP on the loopback.
  */
class HttpTrailersSuite extends IoSuite:

  private def parts(count: Int): Stream[Chunk[Byte]] =
    Stream((1 to count)*).map(n => ByteChunk.wrap(s"part $n\n".getBytes("UTF-8")))

  private val handler: HttpHandler = ContentEncoding.handler(
    HttpHandler: request =>
      request.target match
        case "/counted" =>
          // What trails it is asked for when the body has been written, and not before.
          var sent = 0
          val body = HttpBody.Streamed(parts(3).map { part => sent += part.size; part })
          HttpResponse(200, Nil, HttpBody.Trailed(body, () => Seq(Header("X-Sent", sent.toString))))
        case "/large" =>
          val text = HttpBody.Bytes(Array.fill[Byte](4000)('a'))
          HttpResponse(
            200,
            Seq(Header("Content-Type", "text/plain")),
            HttpBody.Trailed(text, () => Seq(Header("X-Kind", "large")))
          )
        case "/trailed" =>
          val body = request.body
          val before = body.trailers
          val all = Http1.all(body)
          val after = body.trailers.map(header => s"${header.name.toLowerCase}=${header.value}").mkString(",")
          HttpResponse(200, Nil, HttpBody.text(s"${before.size} ${all.length} $after"))
        case _ => HttpResponse(404)
  )

  /** For each version of HTTP, a client that speaks it, and where the server is. */
  private def versions(body: (HttpClient, String) => (Scope, Async.Spawn) ?=> Unit)(using
      Io[backend.Interface],
      Async.Spawn
  ): Unit = versions(HttpServer.Settings())(body)

  private def versions(served: HttpServer.Settings)(body: (HttpClient, String) => (Scope, Async.Spawn) ?=> Unit)(using
      Io[backend.Interface],
      Async.Spawn
  ): Unit = Scope:
    val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
    val serving = Future(HttpServer.serve(listener, handler, settings = served))
    val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
    try
      for settings <- Seq(HttpClient.Settings(), HttpClient.Settings(priorKnowledge = true)) do
        body(HttpClient(settings = settings), authority)
    finally serving.cancel()

  private def named(trailers: Seq[Header]): Seq[(String, String)] = trailers.map(h => (h.name.toLowerCase, h.value))

  test("what a server sends after a body is read by the client once it has read the body, and not before") {
    Io.run(using backend):
      versions { (client, authority) =>
        Scope:
          val response = client.send(HttpRequest("GET", "http", authority, "/counted", Nil, HttpBody.Empty))
          assertEquals(response.body.trailers, Nil)
          assertEquals(new String(Http1.all(response.body), "UTF-8"), "part 1\npart 2\npart 3\n")
          assertEquals(named(response.body.trailers), Seq(("x-sent", "21")))
      }
  }

  test("what a client sends after a body is read by the handler once it has read the body") {
    Io.run(using backend):
      versions { (client, authority) =>
        val body =
          HttpBody.Trailed(HttpBody.Streamed(parts(2)), () => Seq(Header("X-Check", "abc"), Header("X-More", "1")))
        val told = Scope:
          new String(
            Http1.all(client.send(HttpRequest("POST", "http", authority, "/trailed", Nil, body)).body),
            "UTF-8"
          )
        assertEquals(told, "0 14 x-check=abc,x-more=1")
        // And a body with none has none.
        val plain = Scope:
          val request = HttpRequest("POST", "http", authority, "/trailed", Nil, HttpBody.text("hello"))
          new String(Http1.all(client.send(request).body), "UTF-8")
        assertEquals(plain, "0 5 ")
      }
  }

  test("a body that a server reads only so much of keeps what trails it") {
    Io.run(using backend):
      versions(HttpServer.Settings(maxBody = 1000)) { (client, authority) =>
        val body = HttpBody.Trailed(HttpBody.Streamed(parts(2)), () => Seq(Header("X-Check", "abc")))
        val told = Scope:
          new String(
            Http1.all(client.send(HttpRequest("POST", "http", authority, "/trailed", Nil, body)).body),
            "UTF-8"
          )
        assertEquals(told, "0 14 x-check=abc")
      }
  }

  test("a body that is compressed on its way keeps what trails it") {
    Io.run(using backend):
      versions { (client, authority) =>
        Scope:
          val response = client.send(HttpRequest("GET", "http", authority, "/large", Nil, HttpBody.Empty))
          assertEquals(Http1.all(response.body).length, 4000)
          assertEquals(named(response.body.trailers), Seq(("x-kind", "large")))
      }
  }
