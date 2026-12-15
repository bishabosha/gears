package gears.async.http.sttpclient

import gears.async.Async
import gears.async.Future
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
import sttp.client4.*
import sttp.model.StatusCode
import sttp.tapir.CodecFormat
import sttp.tapir.server.ServerEndpoint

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

  private val streamed: ServerEndpoint[GearsStreams, Direct] =
    endpoint.post
      .in("stream")
      .in(streamBinaryBody(GearsStreams)(CodecFormat.OctetStream()))
      .out(streamBinaryBody(GearsStreams)(CodecFormat.OctetStream()))
      .serverLogicSuccess[Direct](bytes => bytes)

  private def exchanges(secure: Boolean)(using Io[backend.Interface], Async.Spawn): Unit =
    Scope {
      val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
      Scope {
        val tls = Tls.server(TlsFixtures.localhost)
        val handler = TapirServer.handler(List(hello, moved, echo, streamed))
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
          // Tapir's own interceptor answers what no endpoint takes, and with this where they differ by method too.
          assertEquals(missing.code, StatusCode.MethodNotAllowed)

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
