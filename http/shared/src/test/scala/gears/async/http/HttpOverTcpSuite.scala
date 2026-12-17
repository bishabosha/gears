package gears.async.http

import gears.async.Async
import gears.async.Future
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.streams.ByteChunk
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.tcp
import gears.async.tls.Tls
import gears.async.tls.TlsFixtures

/** The server and the client of HTTP against each other, over TCP on the loopback, plain and secured. */
class HttpOverTcpSuite extends IoSuite:

  private def utf8(source: ByteSource)(using Async): String = new String(Http1.all(source), "UTF-8")

  /** Answers with what it was asked, and echoes a body: in one piece, or as a stream of no known length. */
  private val handler: HttpHandler = HttpHandler: request =>
    request.target match
      case "/hello" =>
        val text = s"${request.method} ${request.scheme}://${request.authority.takeWhile(_ != ':')}${request.target}"
        HttpResponse(200, Seq(Header("Content-Type", "text/plain")), HttpBody.text(text))
      case "/echo"   => HttpResponse(200, Nil, HttpBody.Bytes(Http1.all(request.body)))
      case "/stream" => HttpResponse(200, Nil, HttpBody.Streamed(request.body.reads))
      case "/unread" => HttpResponse(202, Nil, HttpBody.Empty)
      case "/fails"  => throw new IllegalStateException("not for a client to read")
      case _         => HttpResponse(404)

  private def exchanges(secure: Boolean)(using Io[backend.Interface], Async.Spawn): Unit =
    val scheme = if secure then "https" else "http"
    Scope {
      val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
      Scope {
        val tls = Tls.server(TlsFixtures.localhost)
        val serving = Future(HttpServer.serve(listener, handler, if secure then tls else null))
        val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
        def request(method: String, target: String, body: HttpBody = HttpBody.Empty) =
          HttpRequest(method, scheme, authority, target, Seq(Header("X-Test", "1")), body)
        Scope {
          val client = HttpClient(TlsFixtures.trusting)
          Scope {
            val response = client.send(request("GET", "/hello"))
            assertEquals(response.status, 200)
            assertEquals(response.header("content-type"), Some("text/plain"))
            val text = utf8(response.body)
            assertEquals(text, s"GET $scheme://localhost/hello")
          }
          // What answers a HEAD has no body, and says the length a GET's would have had.
          Scope {
            val response = client.send(request("HEAD", "/hello"))
            val none = Http1.all(response.body)
            assertEquals((response.status, none.length), (200, 0))
          }
          val large = Array.tabulate[Byte](300_000)(i => (i * 31 + i / 1000).toByte)
          Scope {
            val response = client.send(request("POST", "/echo", HttpBody.Bytes(large)))
            val echoed = Http1.all(response.body)
            assert(java.util.Arrays.equals(echoed, large))
          }
          // In chunks both ways: neither end knows the length before it is written.
          val parts = Stream(large.grouped(7_000).map(ByteChunk.wrap).toSeq*)
          Scope {
            val response = client.send(request("POST", "/stream", HttpBody.Streamed(parts)))
            val echoed = Http1.all(response.body)
            assert(java.util.Arrays.equals(echoed, large))
          }
          Scope {
            val response = client.send(request("POST", "/unread", HttpBody.Bytes(large)))
            assertEquals(response.status, 202)
          }
          Scope {
            val response = client.send(request("GET", "/fails"))
            val nothing = utf8(response.body)
            assertEquals((response.status, nothing), (500, ""))
          }
          Scope { val response = client.send(request("GET", "/nowhere")); assertEquals(response.status, 404) }
        }
        serving.cancel()
      }
    }

  test("a client's requests are answered by a server, with bodies of a known length and in chunks") {
    Io.run(using backend)(exchanges(secure = false))
  }

  test("a client's requests are answered by a server, over connections that are secured") {
    Io.run(using backend)(exchanges(secure = true))
  }

  test("a connection is kept for the requests that follow, and what is not HTTP is answered and ended") {
    Io.run(using backend):
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val serving = Future(HttpServer.serve(listener, handler))
        val address = listener.address.asInstanceOf[IpSocketAddress]
        Scope {
          val connection = tcp.connect(address)
          val http = new Http1(connection)
          for _ <- 1 to 3 do
            http.writeRequestHead(RequestHead("GET", "/hello", Seq(Header("Host", "localhost"))))
            val head = http.readResponseHead()
            val text = utf8(http.responseBody("GET", head))
            assertEquals((head.status, text), (200, "GET http://localhost/hello"))
            assert(Http1.keptAlive(head.version, head.headers))
          // A client that waits for leave to send its body is given it as the body is read.
          http.writeRequestHead(
            RequestHead(
              "POST",
              "/echo",
              Seq(Header("Host", "localhost"), Header("Content-Length", "2"), Header("Expect", "100-continue"))
            )
          )
          assertEquals(http.readResponseHead().status, 100)
          connection.write(ByteChunk.wrap("ok".getBytes("UTF-8")))
          val echoed = http.readResponseHead()
          val text = utf8(http.responseBody("POST", echoed))
          assertEquals((echoed.status, text), (200, "ok"))
          connection.write(ByteChunk.wrap("not HTTP at all\r\n\r\n".getBytes("UTF-8")))
          val refused = http.readResponseHead()
          assertEquals(refused.status, 400)
          assert(!Http1.keptAlive(refused.version, refused.headers))
          Http1.all(http.responseBody("GET", refused))
          val end = connection.readOrNull()
          assertEquals(end, null)
        }
        serving.cancel()
      }
  }
