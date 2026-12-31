package gears.async.http

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.Future
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.streams.ByteSource
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.tcp
import gears.async.tls.TlsFixtures

import java.io.IOException
import scala.concurrent.duration.*

/** `bytes` compressed as `coding`, in one piece. */
def encoded(coding: String, bytes: Array[Byte])(using Async): Array[Byte] =
  ContentEncoding.encode(coding)(Stream(Bytes.wrap(bytes))).runToList.reduce(_ ++ _).toArray

/** Bodies compressed on their way: as bytes, and between a server and a client over TCP on the loopback. They run over
  * the backend, since on Node what compresses is waited for.
  */
class ContentEncodingSuite extends IoSuite:

  private def source(pieces: Seq[Array[Byte]]): ByteSource = new ByteSource:
    private var left = pieces
    def readOrNull()(using Async): Bytes | Null =
      if left.isEmpty then null
      else
        val next = left.head
        left = left.tail
        Bytes.wrap(next)

  private def decoded(pieces: Seq[Array[Byte]])(using Async): Array[Byte] =
    Scope(Http1.all(ContentEncoding.decode(source(pieces))))

  private def hex(text: String): Array[Byte] = text.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray

  // Varied enough not to vanish, and repeated enough to shrink.
  private val text = (1 to 4000).map(i => s"line $i of a body, ${i * 7919 % 1000}\n").mkString.getBytes("UTF-8")

  // More than is read at once, compressed too.
  private lazy val large = { val bytes = new Array[Byte](1 << 20); new scala.util.Random(7).nextBytes(bytes); bytes }

  test("what is compressed is read back as it was, in each way, wherever the bytes are cut") {
    Io.run(using backend):
      for coding <- List(ContentEncoding.Gzip, ContentEncoding.Deflate) do
        val whole = encoded(coding, text)
        assert(whole.length < text.length / 3, s"$coding made ${whole.length} of ${text.length}")
        val back = decoded(Seq(whole))
        assert(java.util.Arrays.equals(back, text), coding)
        // As a stream, a piece at a time: what each piece came to is there to be read before the next is written.
        val pieces = text.grouped(10_000).map(Bytes.wrap).toSeq
        val streamed = ContentEncoding.encode(coding)(Stream(pieces*)).runToList.map(_.toArray)
        assert(streamed.length >= pieces.length, s"$coding held pieces back: ${streamed.length}")
        val first = Scope(ContentEncoding.decode(source(streamed.take(1))).readOrNull())
        assert(first != null && java.util.Arrays.equals(first.toArray, text.take(10_000)), s"$coding, the first piece")
        val rejoined = decoded(streamed)
        assert(java.util.Arrays.equals(rejoined, text), s"$coding, streamed")
        val small = encoded(coding, "cut anywhere".getBytes("UTF-8"))
        val byByte = decoded(small.toSeq.map(Array(_)))
        assertEquals(new String(byByte, "UTF-8"), "cut anywhere", coding)
      val nothing = decoded(Nil)
      assertEquals(nothing.length, 0)
  }

  test("gzip made elsewhere is read, with a name, a comment and the rest in its header, and one after another") {
    Io.run(using backend):
      val member = hex(
        "1f8b081e000000000003030078797a6e616d652e747874006120636f6d6d656e7400b5e64b5448ca4fa95428c9482c51284f2c56" +
          "48cecf2d284a2d2e4e4d5148cd294e2dcf482d4ad55148a4a22a00bd71434a72000000"
      )
      val expected = "a body that was compressed elsewhere, " * 3
      val read = new String(decoded(Seq(member)), "UTF-8")
      assertEquals(read, expected)
      val byByte = new String(decoded(member.toSeq.map(Array(_))), "UTF-8")
      assertEquals(byByte, expected)
      val twice = new String(decoded(Seq(member, member)), "UTF-8")
      assertEquals(twice, expected * 2)
      // Deflate with no wrapping, which some servers send as `deflate`: the gzip's own, without its header and end.
      val bare = new String(decoded(Seq(member.slice(36, member.length - 8))), "UTF-8")
      assertEquals(bare, expected)
  }

  test("what is cut short, or is not what it says, fails the read that finds it") {
    Io.run(using backend):
      val whole = encoded(ContentEncoding.Gzip, text)
      def failure(pieces: Seq[Array[Byte]]): String =
        try
          decoded(pieces)
          "read"
        catch case e: IOException => "failed"
      val short = failure(Seq(whole.dropRight(20)))
      assertEquals(short, "failed", "cut short")
      val noEnd = failure(Seq(whole.dropRight(4)))
      assertEquals(noEnd, "failed", "cut within its end")
      val spoiled = whole.clone
      spoiled(whole.length / 2) = (spoiled(whole.length / 2) ^ 0x55).toByte
      val wrong = failure(Seq(spoiled))
      assertEquals(wrong, "failed", "spoiled")
      val other = failure(Seq("this is not compressed at all, only text".getBytes("UTF-8")))
      assertEquals(other, "failed", "not compressed")
  }

  test("what is released before its end has been read fails a read, and does not seem to have ended") {
    Io.run(using backend):
      val whole = encoded(ContentEncoding.Gzip, text)
      val half = Scope:
        val half = ContentEncoding.decode(source(whole.grouped(whole.length / 2).toSeq))
        val first = half.readOrNull()
        assert(first != null && first.size < text.length, "the first half came to all of it, or to nothing")
        half // kept past its scope, as code whose captures are not checked can
      val late = scala.util.Try(half.readOrNull())
      assert(late.failed.toOption.exists(_.isInstanceOf[IOException]), s"a read after it was released: $late")
      // One that was read to its end has ended, released or not.
      val all = Scope:
        val all = ContentEncoding.decode(source(Seq(whole)))
        assertEquals(Http1.all(all).length, text.length)
        all
      val after = all.readOrNull()
      assertEquals(after, null)
  }

  test("what is read as it is released is read, or fails, and does not seem to have ended") {
    // On the threads of gears' own, and not a backend's: the reader and what releases it are to run at once.
    import gears.async.default.given
    Async.fromSync:
      val whole = encoded(ContentEncoding.Gzip, text)
      for round <- 1 to 100 do
        val begun = Future.Promise[Unit]()
        val pieces = LazyList.continually(whole).flatMap(_.grouped(500)) // one gzip after another, for ever
        val late = summon[Async.Spawn]
        val reading = Scope:
          val body = ContentEncoding.decode(source(pieces))
          val reading = Future {
            scala.util.Try:
              var more = true
              while more do
                more = body.readOrNull() != null
                begun.complete(scala.util.Success(()))
                AsyncOperations.`yield`()
          }(using late, late)
          begun.asFuture.await
          reading
        val ended = reading.await
        assert(ended.failed.toOption.exists(_.isInstanceOf[IOException]), s"round $round: $ended")
  }

  test("a request is answered in the way it likes best, of those there are") {
    def accepted(header: String): Option[String] = ContentEncoding.accepted(Some(header))
    assertEquals(ContentEncoding.accepted(None), None)
    assertEquals(accepted("gzip, deflate, br"), Some("gzip"))
    assertEquals(accepted("deflate"), Some("deflate"))
    assertEquals(accepted("gzip;q=0.5, deflate;q=0.8"), Some("deflate"))
    assertEquals(accepted("br, zstd"), None)
    assertEquals(accepted("gzip;q=0, *"), Some("deflate"))
    assertEquals(accepted("*;q=0"), None)
    assertEquals(accepted("identity"), None)
    assertEquals(accepted("X-GZIP"), Some("gzip"))
  }

  private def handler(using AsyncOperations): HttpHandler = ContentEncoding.handler(HttpHandler { request =>
    request.target match
      case "/text"  => HttpResponse(200, Seq(Header("Content-Type", "text/plain")), HttpBody.Bytes(text))
      case "/large" => HttpResponse(200, Nil, HttpBody.Bytes(large))
      case "/small" => HttpResponse(200, Nil, HttpBody.text("too small to be worth it"))
      case "/image" => HttpResponse(200, Seq(Header("Content-Type", "image/png")), HttpBody.Bytes(text))
      case "/echo"  => HttpResponse(200, Seq(Header("Vary", "Origin")), HttpBody.Streamed(request.body.reads))
      case "/sent"  =>
        val length = Http1.all(request.body).length
        HttpResponse(200, Nil, HttpBody.text(s"$length ${request.header("Content-Encoding")}"))
      case "/events" =>
        var sent = 0
        ServerSentEvents.response(Stream.ticks(5.millis).map { _ =>
          sent += 1
          ServerSentEvent(s"tick $sent")
        })
      case _ => HttpResponse(404)
  })

  test("a server compresses what it answers where it is asked to, and a client reads it as it was") {
    Io.run(using backend):
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val serving = Future(HttpServer.serve(listener, handler))
        val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
        def request(target: String, body: HttpBody = HttpBody.Empty, headers: Seq[Header] = Nil) =
          HttpRequest(if body == HttpBody.Empty then "GET" else "POST", "http", authority, target, headers, body)
        val client = HttpClient(TlsFixtures.trusting)
        // As it is on its way: a client that says itself what it accepts is given the body as it was sent.
        val asIs = Seq(Header("Accept-Encoding", "gzip"))
        val (coding, vary, onTheWay) = Scope:
          val response = client.send(request("/text", headers = asIs))
          (response.header("Content-Encoding"), response.header("Vary"), Http1.all(response.body))
        assertEquals((coding, vary), (Some("gzip"), Some("Accept-Encoding")))
        assert(onTheWay.length < text.length / 3, s"${onTheWay.length} of ${text.length} on the way")
        // And as it was, to one that leaves it to the client, which says nothing of how it came.
        val (hidden, read) = Scope:
          val response = client.send(request("/text"))
          (response.header("Content-Encoding"), Http1.all(response.body))
        assertEquals(hidden, None)
        assert(java.util.Arrays.equals(read, text))
        // Part of it read, and the rest after the scope of its request: compressed or not, that is no end of it.
        for headers <- List(Nil, asIs) do
          val body = Scope:
            val body = client.send(request("/large", headers = headers)).body
            val held1 = body.readOrNull() != null
            assert(held1)
            body // kept past its scope, as code whose captures are not checked can
          val late = scala.util.Try(Http1.all(body).length)
          assert(late.isFailure, s"the rest of a body read after its request, asked for with $headers: $late")
        // Not what is small, nor what is compressed already, nor for one that does not ask.
        for target <- List("/small", "/image") do
          val coding = Scope(client.send(request(target, headers = asIs)).header("Content-Encoding"))
          assertEquals(coding, None, target)
        val plain = Scope(HttpClient(TlsFixtures.trusting, compressed = false).send(request("/text")).header("Vary"))
        assertEquals(plain, None)
        // A body that is a stream, both ways: sent compressed, read by the handler as it was, and answered compressed.
        val sent =
          HttpBody.Streamed(ContentEncoding.encode("deflate")(Stream(text.grouped(9000).map(Bytes.wrap).toSeq*)))
        val (echoVary, echoed) = Scope:
          val response = client.send(request("/echo", sent, Seq(Header("Content-Encoding", "deflate"))))
          (response.header("Vary"), Http1.all(response.body))
        assertEquals(echoVary, Some("Origin, Accept-Encoding"))
        assert(java.util.Arrays.equals(echoed, text))
        val told = Scope:
          val body = HttpBody.Bytes(encoded("gzip", text))
          new String(Http1.all(client.send(request("/sent", body, Seq(Header("Content-Encoding", "gzip")))).body))
        assertEquals(told, s"${text.length} None")
        val refused =
          Scope(client.send(request("/sent", HttpBody.text("x"), Seq(Header("Content-Encoding", "br")))).status)
        assertEquals(refused, 415)
        // Events arrive as they are sent, though compressed: each is flushed.
        val ticks = Scope(ServerSentEvents.events(client.send(request("/events"))).take(3).runToList)
        assertEquals(ticks.map(_.data), List("tick 1", "tick 2", "tick 3"))
        serving.cancel()
      }
  }
