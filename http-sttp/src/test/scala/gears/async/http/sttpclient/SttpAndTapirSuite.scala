package gears.async.http.sttpclient

import gears.async.Async
import gears.async.Future
import gears.async.http.HttpClient
import gears.async.http.HttpServer
import gears.async.http.IoSuite
import gears.async.http.direct.Direct
import gears.async.http.direct.GearsStreams
import gears.async.http.tapirserver.TapirServer
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.tcp
import gears.async.tls.Tls
import gears.async.tls.TlsFixtures

import java.util.concurrent.atomic.AtomicInteger

import sttp.capabilities.Streams
import sttp.capabilities.WebSockets
import sttp.client4.*
import sttp.client4.ws.async.*
import sttp.model.StatusCode
import sttp.tapir.CodecFormat
import sttp.tapir.server.ServerEndpoint
import sttp.ws.WebSocketClosed
import sttp.ws.WebSocketFrame

/** Requests sent with sttp's client and answered by tapir's server, both over `gears.async.http`, on the loopback. */
class SttpAndTapirSuite extends IoSuite:
  import sttp.tapir.*

  private val calls = AtomicInteger()

  private val hello: ServerEndpoint[GearsStreams, Direct] =
    endpoint.get
      .in("hello")
      .in(query[String]("name"))
      .out(stringBody)
      .serverLogicSuccess[Direct] { name =>
        // The logic suspends as gears code does, on a future of its own.
        val greeting = Async.group(Future(s"hello, $name").await)
        calls.incrementAndGet()
        greeting
      }

  private val moved: ServerEndpoint[GearsStreams, Direct] =
    endpoint.get
      .in("old")
      .out(statusCode(StatusCode.Found))
      .out(header[String]("Location"))
      .serverLogicSuccess[Direct](_ => "/hello?name=redirected")

  private val echo: ServerEndpoint[GearsStreams, Direct] =
    endpoint.post.in("echo").in(stringBody).out(stringBody).errorOut(stringBody).serverLogic[Direct] { text =>
      if text.isEmpty then Left("nothing to echo") else Right(text.reverse)
    }

  /** How much it is sent, and the sum of it. */
  private val sized: ServerEndpoint[GearsStreams, Direct] =
    endpoint.post.in("sized").in(byteArrayBody).out(stringBody).serverLogicSuccess[Direct] { bytes =>
      s"${bytes.length} ${bytes.map(_ & 0xff).sum}"
    }

  private val streamed: ServerEndpoint[GearsStreams, Direct] =
    endpoint.post
      .in("stream")
      .in(streamBinaryBody(GearsStreams)(CodecFormat.OctetStream()))
      .out(streamBinaryBody(GearsStreams)(CodecFormat.OctetStream()))
      .serverLogicSuccess[Direct](bytes => bytes)

  /** What it is sent in parts, told back: each part's name, the file it was, and how much it carries. */
  private val parted: ServerEndpoint[GearsStreams, Direct] =
    endpoint.post
      .in("parted")
      .in(multipartBody)
      .out(stringBody)
      .serverLogicSuccess[Direct] { parts =>
        parts
          .map(part => s"${part.name}:${part.fileName.getOrElse("-")}:${part.body.length}")
          .sorted
          .mkString(" ")
      }

  private val reversing: ServerEndpoint[GearsStreams & WebSockets, Direct] =
    endpoint.get
      .in("reversing")
      .out(webSocketBody[String, CodecFormat.TextPlain, String, CodecFormat.TextPlain](GearsStreams))
      .serverLogicSuccess[Direct](_ => (received: Stream[String]) => received.map(_.reverse))

  /** Web sockets asked for with sttp's client, of tapir's server: `second`, as streams of a connection that speaks
    * HTTP/2, which is agreed on as it is secured.
    */
  private def sockets(secure: Boolean, second: Boolean)(using Io[backend.Interface], Async.Spawn): Unit =
    Scope {
      val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
      Scope {
        val context = if second then TlsFixtures.localhost.protocols("h2", "http/1.1") else TlsFixtures.localhost
        val handler = TapirServer.handler(List(hello, reversing), compressSockets = true)
        val serving = Future(HttpServer.serve(listener, handler, if secure then Tls.server(context) else null))
        val port = listener.address.asInstanceOf[IpSocketAddress].port
        val base = uri"${if secure then "wss" else "ws"}://localhost:$port"
        Scope {
          val client = HttpClient(TlsFixtures.trusting)
          val backend = GearsBackend(client)
          // Used as it is open: sent to and received from, a frame at a time, and closed.
          val spoken = basicRequest
            .get(uri"$base/reversing")
            .response(asWebSocket[Direct, List[String]] { socket =>
              val open = socket.isOpen()
              socket.sendText("abc")
              val first = socket.receiveText()
              socket.sendText("héllo")
              val next = socket.receiveText()
              socket.send(WebSocketFrame.Ping("there?".getBytes))
              socket.sendText("after the ping")
              val after = socket.receiveText()
              socket.close()
              val end = socket.receive()
              val closed =
                try
                  socket.receive()
                  "received"
                catch case _: WebSocketClosed => "closed"
              List(open.toString, first, next, after, end.isInstanceOf[WebSocketFrame.Close].toString, closed)
            })
            .send(backend)
          assertEquals(spoken.body, Right(List("true", "cba", "olléh", "gnip eht retfa", "true", "closed")))
          assertEquals(spoken.header("Sec-WebSocket-Extensions"), None)

          // A backend told to compress its sockets does, with a server that agrees to, and says so.
          val pressing = GearsBackend(client, compressSockets = true)
          val long = "héllo, wörld " * 400
          val pressed = basicRequest
            .get(uri"$base/reversing")
            .response(asWebSocket[Direct, List[String]] { socket =>
              socket.sendText(long)
              val first = socket.receiveText()
              socket.sendText(long)
              val again = socket.receiveText()
              socket.close()
              List(first, again)
            })
            .send(pressing)
          assertEquals(pressed.body, Right(List(long.reverse, long.reverse)))
          assertEquals(pressed.header("Sec-WebSocket-Extensions"), Some("permessage-deflate"))

          // As a stream of what is received to what is sent, which ends the socket by what it sends.
          val seen = java.util.concurrent.ConcurrentLinkedQueue[String]()
          val words = List("one", "two", "three")
          val piped = basicRequest
            .get(uri"$base/reversing")
            .response(sttp.client4.ws.stream.asWebSocketStreamAlways(GearsStreams) {
              (received: Stream[WebSocketFrame.Data[?]]) =>
                val asked: Stream[WebSocketFrame] = Stream(WebSocketFrame.text(words.head))
                asked ++ received.map {
                  case WebSocketFrame.Text(text, _, _) =>
                    seen.add(text)
                    if seen.size < words.size then WebSocketFrame.text(words(seen.size))
                    else WebSocketFrame.close
                  case other => WebSocketFrame.close
                }
            })
            .send(backend)
          assertEquals(seen.toArray.toList, words.map(_.reverse))

          // What is not a socket is what the request makes of an answer that is none: with its status.
          val missing = basicRequest
            .get(uri"$base/nowhere")
            .response(asWebSocket[Direct, String](_ => "a socket"))
            .send(backend)
          assert(missing.body.isLeft, missing.body)
          assertEquals(missing.code, StatusCode.NotFound)

          // And requests go on beside them: over the one connection, where it speaks HTTP/2.
          val scheme = if secure then "https" else "http"
          val greeted = basicRequest.get(uri"$scheme://localhost:$port/hello?name=after").send(backend)
          assertEquals(greeted.body, Right("hello, after"))
          if second then assertEquals(client.opened, 1)
        }
        serving.cancel()
      }
    }

  test("web sockets asked for with sttp are served by tapir") {
    Io.run(using backend)(sockets(secure = false, second = false))
  }

  test("web sockets asked for with sttp are served by tapir, over connections that are secured") {
    Io.run(using backend)(sockets(secure = true, second = false))
  }

  test("web sockets asked for with sttp are served by tapir, as streams of a connection that speaks HTTP/2") {
    Io.run(using backend)(sockets(secure = true, second = true))
  }

  private def exchanges(secure: Boolean)(using Io[backend.Interface], Async.Spawn): Unit =
    Scope {
      val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
      Scope {
        val tls = Tls.server(TlsFixtures.localhost)
        val handler = TapirServer.handler(List(hello, moved, echo, streamed, parted, sized))
        val serving = Future(HttpServer.serve(listener, handler, if secure then tls else null))
        val port = listener.address.asInstanceOf[IpSocketAddress].port
        val base = uri"${if secure then "https" else "http"}://localhost:$port"
        Scope {
          val backend = GearsBackend(TlsFixtures.trusting)
          val before = calls.get
          val greeted = basicRequest.get(uri"$base/hello?name=gears").send(backend)
          assertEquals(greeted.body, Right("hello, gears"))
          assertEquals(calls.get, before + 1)

          val redirected = basicRequest.get(uri"$base/old").send(backend)
          assertEquals(redirected.body, Right("hello, redirected"))

          val echoed = basicRequest.post(uri"$base/echo").body("abc").send(backend)
          assertEquals(echoed.body, Right("cba"))

          val refused = basicRequest.post(uri"$base/echo").body("").send(backend)
          assertEquals(refused.code, StatusCode.BadRequest)
          assertEquals(refused.body, Left("nothing to echo"))

          val missing = basicRequest.get(uri"$base/nowhere").send(backend)
          // What no endpoint has a path for is not there.
          assertEquals(missing.code, StatusCode.NotFound)

          // A body of several parts: text, and bytes that were a file.
          val told = basicRequest
            .post(uri"$base/parted")
            .multipartBody(
              multipart("title", "héllo"),
              multipart("data", Array.tabulate[Byte](5000)(_.toByte)).fileName("a.bin"),
              multipart("empty", "")
            )
            .send(backend)
          assertEquals(told.body, Right("data:a.bin:5000 empty:-:0 title:-:6"))

          // A body that is a file, of more than a read's worth, and a file that is a part of a form.
          val content = Array.tabulate[Byte](70000)(i => (i * 31 + i / 256).toByte)
          val file = TestFiles.make(content)
          val whole = basicRequest
            .post(uri"$base/sized")
            .body(FileBody(file, sttp.model.MediaType.ApplicationOctetStream))
            .send(backend)
          assertEquals(whole.body, Right(s"70000 ${content.map(_ & 0xff).sum}"))
          val formed = basicRequest
            .post(uri"$base/parted")
            .multipartBody(
              multipart("title", "a file"),
              multipart("data", FileBody(file, sttp.model.MediaType.ApplicationOctetStream)).fileName("a.bin")
            )
            .send(backend)
          assertEquals(formed.body, Right("data:a.bin:70000 title:-:6"))

          // A body that is a stream, each way: neither end has it whole.
          val large = Array.tabulate[Byte](200_000)(i => (i * 13 + i / 512).toByte)
          val parts: Stream[Chunk[Byte]] = Stream(large.grouped(5_000).map(ByteChunk.wrap).toSeq*)
          val collect: Stream[Chunk[Byte]] => Direct[Array[Byte]] = bytes =>
            val out = new java.io.ByteArrayOutputStream
            bytes.evalSink(chunk => out.write(chunk.toArray)).foreachDrop
            out.toByteArray
          val returned = basicRequest
            .post(uri"$base/stream")
            .streamBody(GearsStreams)(parts)
            .response(asStreamAlways[Direct, Array[Byte], GearsStreams](GearsStreams)(collect))
            .send(backend)
          assert(java.util.Arrays.equals(returned.body, large))

          // A response kept in a file, which is not there before, and one kept in it again, which is shorter.
          for sent <- Seq(large, content) do
            val kept = basicRequest
              .post(uri"$base/stream")
              .body(sent)
              .response(asFile(TestFiles.fresh()))
              .send(backend)
            val (name, bytes) = TestFiles.read(kept.body.toOption.get)
            assertEquals(name, "response.bin")
            assert(java.util.Arrays.equals(bytes, sent), s"a response of ${sent.length} bytes, kept")
          val again = TestFiles.fresh()
          for sent <- Seq(large, content) do
            val kept = basicRequest.post(uri"$base/stream").body(sent).response(asFile(again)).send(backend)
            assert(java.util.Arrays.equals(TestFiles.read(kept.body.toOption.get)(1), sent), "kept over another")
          // What is not well answered is not kept: its body is what the request makes of it.
          val unkept = basicRequest.get(uri"$base/nowhere").response(asFile(TestFiles.fresh())).send(backend)
          assert(unkept.body.isLeft, unkept.body)
        }
        serving.cancel()
      }
    }

  test("requests sent with sttp are answered by tapir") {
    Io.run(using backend)(exchanges(secure = false))
  }

  test("requests sent with sttp are answered by tapir, over connections that are secured") {
    Io.run(using backend)(exchanges(secure = true))
  }
