package gears.async.http

import gears.async.Future
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.streams.Scope
import gears.async.streams.net.tcp

import scala.scalajs.js
import scala.scalajs.js.typedarray.Int8Array
import scala.scalajs.js.wasm.JSPI.allowOrphanJSAwait

/** A server of ours and a web socket client that is not: Node's own (`WebSocket`, which is undici's). It offers to
  * compress, as a browser does.
  */
class NodeWebSocketSuite extends IoSuite:

  /** What Node's client says came of sending `messages`, each after the echo of the one before: the extensions agreed
    * on, the echoes, and the code it was closed with.
    */
  private def exchange(url: String, messages: Seq[String | Array[Byte]]): (String, Seq[String | Seq[Byte]], Int) =
    val echoes = Seq.newBuilder[String | Seq[Byte]]
    var extensions = ""
    val closed = js.await(new js.Promise[Int]((resolve, reject) =>
      val socket = js.Dynamic.newInstance(js.Dynamic.global.WebSocket)(url)
      socket.binaryType = "arraybuffer"
      var at = 0
      def next(): Unit =
        if at == messages.length then socket.close(1000, "done")
        else
          (messages(at): Any) match
            case text: String => socket.send(text)
            case bytes        =>
              val array = bytes.asInstanceOf[Array[Byte]]
              val view = new Int8Array(array.length)
              for i <- array.indices do view(i) = array(i)
              socket.send(view)
          at += 1
      socket.onopen = (() =>
        extensions = socket.extensions.asInstanceOf[String]
        next()
      ): js.Function0[Unit]
      socket.onmessage = ((event: js.Dynamic) =>
        (event.data: Any) match
          case text: String => echoes += text
          case buffer       => echoes += new Int8Array(buffer.asInstanceOf[js.typedarray.ArrayBuffer]).toSeq
        next()
      ): js.Function1[js.Dynamic, Unit]
      socket.onerror = (
          (event: js.Dynamic) => reject(new js.Error(s"The client failed: ${event.message}"))
      ): js.Function1[js.Dynamic, Unit]
      socket.onclose = ((event: js.Dynamic) => resolve(event.code.asInstanceOf[Int])): js.Function1[js.Dynamic, Unit]
    ))
    (extensions, echoes.result(), closed)

  test("Node's own client and a server of ours compress where the server was asked to, and what is sent comes back") {
    Io.run(using backend):
      Scope:
        def echo(compress: Boolean): HttpHandler = HttpHandler: request =>
          WebSocket.accept(request.head, compress = compress)(socket => socket.messages.foreach(socket.send))
        var x = 0x2545f491
        def noise(size: Int): Array[Byte] = Array.fill(size) { x ^= x << 13; x ^= x >>> 17; x ^= x << 5; x.toByte }
        // Of each length the frames say differently, what compresses and what does not, and the same thing again.
        val messages: Seq[String | Array[Byte]] =
          Seq(0, 1, 63, 64, 125, 126, 65_535, 65_536, 300_000).flatMap: size =>
            Seq[String | Array[Byte]](("héllo wörld " * (size / 12 + 1)).take(size), noise(size))
          ++ Seq.fill(4)("the same thing, said again and again and again, as often as it takes")
        val sent = messages.map:
          case text: String => text
          case bytes        => bytes.asInstanceOf[Array[Byte]].toSeq
        for compress <- Seq(true, false) do
          val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
          val serving = Future(HttpServer.serve(listener, echo(compress)))
          val port = listener.address.asInstanceOf[IpSocketAddress].port
          val (extensions, echoes, closed) = exchange(s"ws://127.0.0.1:$port/", messages)
          assertEquals(extensions, if compress then "permessage-deflate" else "")
          assertEquals(echoes.length, sent.length)
          for ((echo, was), at) <- echoes.zip(sent).zipWithIndex do assert(echo == was, s"message $at")
          assertEquals(closed, 1000)
          serving.cancel()
  }
