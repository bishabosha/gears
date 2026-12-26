package gears.async.http

import gears.async.Async
import gears.async.default.given
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.net.Connection

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets.ISO_8859_1

/** HTTP/1.1 read from and written to bytes in memory. */
class Http1Suite extends munit.FunSuite:

  /** A connection that is read as `incoming`, a part at a time, and keeps what is written to it. */
  private final class Wire(incoming: Seq[Array[Byte]]) extends Connection:
    private var left = incoming.toList
    private val out = new ByteArrayOutputStream
    def readOrNull()(using Async): Chunk[Byte] | Null = left match
      case Nil          => null
      case part :: rest =>
        left = rest
        ByteChunk.wrap(part)
    def write(bytes: Chunk[Byte])(using Async): Unit = out.write(bytes.toArray)
    def endOfOutput()(using Async): Unit = ()
    def abandon(): Unit = ()
    def reset(): Unit = ()
    def localAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = gears.async.io.UnixAddress("")
    def peerAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = gears.async.io.UnixAddress("")
    def readWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = ()
    def readUntil(nanoTime: Long): Unit = ()
    def writeWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = ()
    def written: String = new String(out.toByteArray, ISO_8859_1)

  /** A connection that is read a byte at a time, and has nothing in time once, before the byte at `late`. */
  private final class Late(text: String, late: Int) extends Connection:
    private var at = 0
    private var failed = false
    def readOrNull()(using Async): Chunk[Byte] | Null =
      if at == late && !failed then
        failed = true
        throw new java.util.concurrent.TimeoutException("nothing in time")
      else if at == text.length then null
      else
        at += 1
        ByteChunk.wrap(Array(text.charAt(at - 1).toByte))
    def write(bytes: Chunk[Byte])(using Async): Unit = ()
    def endOfOutput()(using Async): Unit = ()
    def abandon(): Unit = ()
    def reset(): Unit = ()
    def localAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = gears.async.io.UnixAddress("")
    def peerAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = gears.async.io.UnixAddress("")
    def readWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = ()
    def readUntil(nanoTime: Long): Unit = ()
    def writeWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = ()

  private def whole(text: String): Wire = new Wire(Seq(text.getBytes(ISO_8859_1)))

  /** `text` as it arrives a byte at a time: nothing may depend on where what is read was split. */
  private def byByte(text: String): Wire = new Wire(text.getBytes(ISO_8859_1).toSeq.map(Array(_)))

  private def text(bytes: Array[Byte]): String = new String(bytes, ISO_8859_1)

  private val Two =
    "POST /first?x=1 HTTP/1.1\r\nHost: example.org\r\nContent-Length: 5\r\n\r\nhello" +
      "GET /second HTTP/1.1\r\nhost: example.org\r\n\r\n"

  test("a read of a body that had nothing in time may be made again, wherever in the body that was") {
    Async.fromSync:
      val head = "POST / HTTP/1.1\r\nHost: example.org\r\nTransfer-Encoding: chunked\r\n\r\n"
      val sent = head + "5\r\nhello\r\n6;x=y\r\n world\r\n0\r\nX-One: 1\r\nX-Two: 2\r\n\r\n"
      for late <- head.length until sent.length do
        val http = new Http1(new Late(sent, late))
        val body = http.requestBody(http.readRequestHead().nn)
        val read = new ByteArrayOutputStream
        var failures = 0
        var ended = false
        while !ended do
          try
            val chunk = body.readOrNull()
            if chunk == null then ended = true else read.write(chunk.toArray)
          catch case _: java.util.concurrent.TimeoutException => failures += 1
        val clue = s"late at ${late - head.length}"
        assertEquals(failures, 1, clue)
        assertEquals(text(read.toByteArray), "hello world", clue)
        assertEquals(body.trailers, Seq(Header("X-One", "1"), Header("X-Two", "2")), clue)
  }

  test("requests that follow each other are read, each with its body, wherever what arrives is split") {
    Async.fromSync:
      for wire <- List(whole(Two), byByte(Two)) do
        val http = new Http1(wire)
        val first = http.readRequestHead().nn
        assertEquals((first.method, first.target), ("POST", "/first?x=1"))
        assertEquals(first.headers, Seq(Header("Host", "example.org"), Header("Content-Length", "5")))
        val body = text(Http1.all(http.requestBody(first)))
        assertEquals(body, "hello")
        val second = http.readRequestHead().nn
        assertEquals(
          (second.method, second.target, second.header("Host")),
          ("GET", "/second", Some("example.org"))
        )
        val none = Http1.all(http.requestBody(second))
        assertEquals(none.length, 0)
        val end = http.readRequestHead()
        assertEquals(end, null)
  }

  test("a body that was not read is passed over before the next request") {
    Async.fromSync:
      val http = new Http1(byByte(Two))
      val first = http.readRequestHead().nn
      http.requestBody(first)
      assert(http.bodyUnread)
      val second = http.readRequestHead().nn
      assertEquals(second.target, "/second")
  }

  private val InChunks =
    "POST /upload HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n" +
      "5\r\nhello\r\n" + "B ;name=value\r\n, in chunks\r\n" + "0\r\nTrailing: dropped\r\n\r\n" +
      "GET /after HTTP/1.1\r\nHost: h\r\n\r\n"

  test("a body in chunks is read as its bytes, to its last chunk and what trails it") {
    Async.fromSync:
      for wire <- List(whole(InChunks), byByte(InChunks)) do
        val http = new Http1(wire)
        val head = http.readRequestHead().nn
        val body = text(Http1.all(http.requestBody(head)))
        assertEquals(body, "hello, in chunks")
        val after = http.readRequestHead().nn
        assertEquals(after.target, "/after")
  }

  test("a response's body is as long as it says, or goes on to the connection's end, or is none") {
    Async.fromSync:
      val http = new Http1(byByte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nokHTTP/1.1 204 No Content\r\n\r\n"))
      val ok = http.readResponseHead()
      assertEquals(ok.status, 200)
      val body = text(Http1.all(http.responseBody("GET", ok)))
      assertEquals(body, "ok")
      val empty = http.readResponseHead()
      assertEquals(empty.status, 204)
      val none = Http1.all(http.responseBody("GET", empty))
      assertEquals(none.length, 0)

      val closing = new Http1(byByte("HTTP/1.0 200 OK\r\n\r\nall that is left"))
      val rest = closing.readResponseHead()
      val left = text(Http1.all(closing.responseBody("GET", rest)))
      assertEquals(left, "all that is left")
      assert(!Http1.keptAlive(rest.version, rest.headers))

      // What answers a HEAD says the length a GET's body would have, and has none.
      val head = new Http1(whole("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n"))
      val answered = head.readResponseHead()
      val nothing = Http1.all(head.responseBody("HEAD", answered))
      assertEquals(nothing.length, 0)
  }

  private def refused(request: String)(using Async): HttpException =
    intercept[HttpException]:
      val http = new Http1(byByte(request))
      val head = http.readRequestHead().nn
      Http1.all(http.requestBody(head))

  test("what is not HTTP, or could be read two ways, is refused") {
    Async.fromSync:
      refused("GET / HTTP/1.1\r\nHost : example.org\r\n\r\n")
      refused("GET / HTTP/1.1\r\nHost: a\r\n continued\r\n\r\n")
      refused("GET /a b HTTP/1.1\r\nHost: h\r\n\r\n")
      refused("POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n")
      refused("POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\nhello!")
      refused("POST / HTTP/1.1\r\nHost: h\r\nContent-Length: -1\r\n\r\n")
      refused("POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 10\r\n\r\nshort")
      refused("POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n")
      refused("POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nabc\r\n0\r\n\r\n")
      assertEquals(refused("GET / HTTP/2.0\r\n\r\n").status, 505)
      assertEquals(refused("POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: gzip\r\n\r\n").status, 501)
      val long = "GET / HTTP/1.1\r\nHost: h\r\n" + ("X-Fill: " + "x" * 1000 + "\r\n") * 100 + "\r\n"
      assertEquals(refused(long).status, 431)
      assertEquals(refused("GET /" + "x" * 100_000).status, 431)
      // A chunk whose length, or whose end, is a line ended by LF alone, or whose length has a space before it: each
      // is where one reader takes a chunk to end and another does not.
      val chunked = "POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n"
      refused(chunked + "5\nhello\r\n0\r\n\r\n")
      refused(chunked + "5;a=b\nhello\r\n0\r\n\r\n")
      refused(chunked + "5\r\nhello\n0\r\n\r\n")
      refused(chunked + "5\r\nhello\r\n0\n\r\n")
      refused(chunked + " 5\r\nhello\r\n0\r\n\r\n")
      refused(chunked + "5\u000b\r\nhello\r\n0\r\n\r\n")
      // A control character in a value, or in what is asked for: a CR that ends no line, a zero.
      refused("GET / HTTP/1.1\r\nHost: h\r\nX-A: b\rX-C: d\r\n\r\n")
      refused("GET / HTTP/1.1\r\nHost: h\r\nX-A: b\u0000c\r\n\r\n")
      refused("GET /a\rb HTTP/1.1\r\nHost: h\r\n\r\n")
      // No Host over HTTP/1.1, or more than one over either.
      assertEquals(refused("GET / HTTP/1.1\r\n\r\n").status, 400)
      refused("GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n")
      refused("GET / HTTP/1.0\r\nHost: a\r\nhost: a\r\n\r\n")
      // A target that is a URL with nowhere in it, or with a user in it.
      refused("GET http:///a HTTP/1.1\r\nHost: h\r\n\r\n")
      refused("GET http://user@h/a HTTP/1.1\r\nHost: h\r\n\r\n")
  }

  test("a target that is a whole URL is read as its host and what is asked of it, and HTTP/1.0 needs no Host") {
    Async.fromSync:
      def head(request: String): RequestHead = new Http1(byByte(request)).readRequestHead().nn
      def host(of: RequestHead): Seq[String] = of.headers.filter(_.name.equalsIgnoreCase("Host")).map(_.value)
      val whole = head("GET http://example.org:8080/a/b?c=d HTTP/1.1\r\nHost: other\r\nX-A: b\r\n\r\n")
      assertEquals((whole.target, host(whole)), ("/a/b?c=d", Seq("example.org:8080")))
      assertEquals(whole.headers.filter(_.name == "X-A").map(_.value), Seq("b"))
      val bare = head("GET HTTPS://example.org HTTP/1.1\r\nHost: example.org\r\n\r\n")
      assertEquals((bare.target, host(bare)), ("/", Seq("example.org")))
      val asked = head("GET http://example.org?c=d HTTP/1.1\r\nHost: example.org\r\n\r\n")
      assertEquals((asked.target, host(asked)), ("/?c=d", Seq("example.org")))
      // What is not a URL is as it was: a path, all of a server, or where a tunnel is to go.
      assertEquals(head("OPTIONS * HTTP/1.1\r\nHost: h\r\n\r\n").target, "*")
      assertEquals(head("CONNECT example.org:443 HTTP/1.1\r\nHost: example.org:443\r\n\r\n").target, "example.org:443")
      assertEquals(head("GET /a?next=http://b/c HTTP/1.1\r\nHost: h\r\n\r\n").target, "/a?next=http://b/c")
      val old = head("GET /a HTTP/1.0\r\n\r\n")
      assertEquals((old.target, host(old)), ("/a", Nil))
  }

  test("what is written is read back as it was: a request with its length, and a response in chunks") {
    Async.fromSync:
      val out = whole("")
      val writing = new Http1(out)
      writing.writeRequestHead(
        RequestHead("PUT", "/item", Seq(Header("Host", "h"), Header("Content-Length", "3")))
      )
      writing.writeBody(Http1.bytes("abc".getBytes(ISO_8859_1)), 3)
      writing.writeResponseHead(ResponseHead(201, Seq(Header("Transfer-Encoding", "chunked"))))
      val parts = List("in ", "", "chunks").iterator
      writing.writeChunkedBody(new gears.async.streams.ByteSource:
        def readOrNull()(using Async): Chunk[Byte] | Null =
          if parts.hasNext then ByteChunk.wrap(parts.next().getBytes(ISO_8859_1)) else null)

      val reading = new Http1(byByte(out.written))
      val request = reading.readRequestHead().nn
      assertEquals((request.method, request.target), ("PUT", "/item"))
      val sent = text(Http1.all(reading.requestBody(request)))
      assertEquals(sent, "abc")
      val response = reading.readResponseHead()
      assertEquals(response.status, 201)
      val answered = text(Http1.all(reading.responseBody("PUT", response)))
      assertEquals(answered, "in chunks")
  }

  test("a header or a target that would begin another line is not written, nor a body of another length") {
    Async.fromSync:
      val http = new Http1(whole(""))
      intercept[IllegalArgumentException]:
        http.writeResponseHead(ResponseHead(200, Seq(Header("Location", "/a\r\nSet-Cookie: stolen"))))
      intercept[IllegalArgumentException]:
        http.writeResponseHead(ResponseHead(200, Seq(Header("Bad Name", "v"))))
      intercept[IllegalArgumentException](http.writeRequestHead(RequestHead("GET", "/a b", Nil)))
      intercept[java.io.IOException](http.writeBody(Http1.bytes("abc".getBytes(ISO_8859_1)), 5))
      intercept[java.io.IOException](http.writeBody(Http1.bytes("abc".getBytes(ISO_8859_1)), 2))
  }

  test("a connection is kept for the next message unless it says otherwise, and with HTTP/1.0 only if it says so") {
    assert(Http1.keptAlive("HTTP/1.1", Nil))
    assert(!Http1.keptAlive("HTTP/1.1", Seq(Header("Connection", "Close"))))
    assert(!Http1.keptAlive("HTTP/1.0", Nil))
    assert(Http1.keptAlive("HTTP/1.0", Seq(Header("connection", "foo, Keep-Alive"))))
  }
