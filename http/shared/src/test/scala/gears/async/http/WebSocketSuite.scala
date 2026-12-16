package gears.async.http

import gears.async.Async
import gears.async.Future
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.streams.ByteChunk
import gears.async.streams.Scope
import gears.async.streams.net.tcp
import gears.async.tls.Tls
import gears.async.tls.TlsFixtures

import java.util.concurrent.TimeoutException
import scala.concurrent.duration.*

import WebSocketMessage.Binary
import WebSocketMessage.Text

/** Web sockets: the frames, against bytes written by hand, and a server and a client over TCP on the loopback. */
class WebSocketSuite extends IoSuite:

  private def hex(text: String): Array[Byte] =
    text.filterNot(_ == ' ').grouped(2).map(Integer.parseInt(_, 16).toByte).toArray

  private def shown(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xff}%02x").mkString

  test("the answer to a client's key is the one the protocol gives, and SHA-1 is SHA-1") {
    assertEquals(WebSocket.acceptKey("dGhlIHNhbXBsZSBub25jZQ=="), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
    assertEquals(shown(WebSocket.sha1("abc".getBytes)), "a9993e364706816aba3e25717850c26c9cd0d89d")
    assertEquals(shown(WebSocket.sha1(Array.emptyByteArray)), "da39a3ee5e6b4b0d3255bfef95601890afd80709")
    // Longer than a block, and of a length that leaves no room for the end in its last.
    assertEquals(shown(WebSocket.sha1(("a" * 119).getBytes)), "ee971065aaa017e0632a8ca6c77bb3bf8b1dfc56")
  }

  test("frames are read as the protocol writes them: masked, in pieces, with a ping between, and the close") {
    Io.run(using backend):
      val (ours, theirs) = pair()
      val socket = new WebSocket(ours, client = false, None, 1 << 20)
      def arrives(frames: String): Unit = theirs.write(ByteChunk.wrap(hex(frames)))
      def written(): String = shown(theirs.readOrNull().nn.toArray)
      // The protocol's own examples: "Hello", masked, whole; then in two pieces, with a ping between them.
      arrives("81 85 37fa213d 7f9f4d5158")
      val hello = socket.receive()
      assertEquals(hello, Text("Hello"))
      arrives("01 83 00000000 48656c")
      arrives("89 85 37fa213d 7f9f4d5158")
      arrives("80 82 00000000 6c6f")
      val pieced = socket.receive()
      assertEquals(pieced, Text("Hello"))
      val pong = written()
      assertEquals(pong, "8a0548656c6c6f") // the ping's bytes, sent back, and not masked by a server
      // A byte at a time, and of a length that takes two bytes to say.
      val long = Array.tabulate[Byte](300)(_.toByte)
      val frame = hex("82 fe 012c 00000000") ++ long
      frame.foreach(b => theirs.write(ByteChunk.wrap(Array(b))))
      val bytes = socket.receive()
      assert(bytes.isInstanceOf[Binary] && java.util.Arrays.equals(bytes.asInstanceOf[Binary].bytes, long))
      // What a server sends is not masked: text, and bytes long enough for a length of eight bytes.
      socket.sendText("Hello")
      val sent = written()
      assertEquals(sent, "810548656c6c6f")
      socket.sendBinary(new Array[Byte](70_000))
      val head = written().take(20)
      assertEquals(head, "827f0000000000011170")
      // The close, with a code and a reason, is answered with both, and is the end.
      arrives("88 87 00000000 03e9 676f696e67") // 1001, "going"
      val end = socket.receive()
      assertEquals(end, null)
      assertEquals(socket.closedWith, Some((1001, "going")))
      val closing = written()
      assertEquals(closing, "880703e9676f696e67")
  }

  test("pings and pongs are given to whoever asks to see them, between messages and within one, answered or not") {
    Io.run(using backend):
      val (ours, theirs) = pair()
      val socket = new WebSocket(ours, client = false, None, 1 << 20)
      def arrives(frames: String): Unit = theirs.write(ByteChunk.wrap(hex(frames)))
      def written(): String = shown(theirs.readOrNull().nn.toArray)
      def payload(control: WebSocketMessage | WebSocketControl | Null): String = control match
        case WebSocketControl.Ping(bytes) => s"ping ${new String(bytes)}"
        case WebSocketControl.Pong(bytes) => s"pong ${new String(bytes)}"
        case other                        => String.valueOf(other)
      // A ping within a message that comes in two pieces: given, and answered; then the message, whole.
      arrives("01 83 00000000 48656c")
      arrives("89 85 37fa213d 7f9f4d5158")
      arrives("80 82 00000000 6c6f")
      val ping = payload(socket.receiveAny())
      assertEquals(ping, "ping Hello")
      val answered = written()
      assertEquals(answered, "8a0548656c6c6f")
      val pieced = socket.receiveAny()
      assertEquals(pieced, Text("Hello"))
      // A pong, which `receive` passes over; and a ping that is not answered here, but by whoever was given it.
      arrives("8a 82 00000000 6869")
      val pong = payload(socket.receiveAny())
      assertEquals(pong, "pong hi")
      arrives("89 82 00000000 6869")
      val unanswered = payload(socket.receiveAny(answerPings = false))
      assertEquals(unanswered, "ping hi")
      socket.pong("hi".getBytes)
      val ours2 = written()
      assertEquals(ours2, "8a026869")
  }

  test("what is not the protocol ends the socket, with the code that says why") {
    Io.run(using backend):
      def refused(frames: String, client: Boolean = false): (Int, String) =
        val (ours, theirs) = pair()
        val socket = new WebSocket(ours, client, None, 1000)
        theirs.write(ByteChunk.wrap(hex(frames)))
        theirs.endOfOutput()
        val code =
          try
            socket.receive()
            0
          catch case e: WebSocketException => e.code
        ours.endOfOutput() // so that there is an end to read, where nothing was said
        val told = theirs.readOrNull()
        // The close it was told with: its kind and its code, without the length and the reason between and after.
        (code, if told == null then "" else shown(told.toArray.take(1) ++ told.toArray.slice(2, 4)))
      val unmasked = refused("81 05 48656c6c6f")
      assertEquals(unmasked, (1002, "8803ea"), "a client's frame that is not masked")
      val masked = refused("81 85 37fa213d 7f9f4d5158", client = true)
      assertEquals(masked._1, 1002, "a server's frame that is masked")
      val reserved = refused("c1 80 00000000")
      assertEquals(reserved._1, 1002, "a bit nothing gives a meaning to")
      val unknown = refused("83 80 00000000")
      assertEquals(unknown._1, 1002, "a kind that is not known")
      val orphan = refused("80 80 00000000")
      assertEquals(orphan._1, 1002, "more of a message that never began")
      val longPing = refused("89 fe 007e 00000000" + "00" * 126)
      assertEquals(longPing._1, 1002, "a long ping")
      val notText = refused("81 82 00000000 c328")
      assertEquals(notText, (1007, "8803ef"), "text that is not UTF-8")
      val tooLong = refused("82 fe 03e9 00000000" + "00" * 1001)
      assertEquals(tooLong, (1009, "8803f1"), "a message too long")
      val cut = refused("81 85 37fa213d 7f9f")
      assertEquals(cut._1, 1006, "a connection that ended within a frame")
      val ended = refused("")
      assertEquals(ended._1, 1006, "a connection that ended, the socket not closed")
  }

  private val handler: HttpHandler = HttpHandler: request =>
    request.target match
      case "/echo" =>
        WebSocket.accept(request.head, protocols = Seq("v2.echo", "v1.echo")) { socket =>
          socket.sendText(s"speaking ${socket.protocol.getOrElse("nothing in particular")}")
          socket.messages.foreach {
            case Text("bye") => socket.close(4000, "you said bye")
            case message     => socket.send(message)
          }
        }
      case "/hello" => HttpResponse(200, Nil, HttpBody.text("not a socket"))
      case _        => HttpResponse(404)

  /** With `second`, over HTTP/2: agreed on as the connection is secured, or known beforehand where it is not. */
  private def exchanges(secure: Boolean, second: Boolean = false)(using Io[backend.Interface], Async.Spawn): Unit =
    Scope {
      val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
      val tls =
        Tls.server(if second then TlsFixtures.localhost.protocols("h2", "http/1.1") else TlsFixtures.localhost)
      val serving = Future(HttpServer.serve(listener, handler, if secure then tls else null))
      val at = s"${if secure then "wss" else "ws"}://localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
      val client =
        HttpClient(TlsFixtures.trusting, settings = HttpClient.Settings(priorKnowledge = second && !secure))
      Scope {
        val socket = WebSocket.connect(client, s"$at/echo", protocols = Seq("v1.echo", "v3.echo"))
        assertEquals(socket.protocol, Some("v1.echo"))
        val greeting = socket.receive()
        assertEquals(greeting, Text("speaking v1.echo"))
        socket.sendText("héllo, wörld")
        val text = socket.receive()
        assertEquals(text, Text("héllo, wörld"))
        // Of each length that is said differently: in a byte, in two, and in eight.
        for size <- List(0, 125, 126, 65_535, 65_536, 300_000) do
          val bytes = Array.tabulate[Byte](size)(i => (i * 31 + i / 251).toByte)
          socket.sendBinary(bytes)
          val back = socket.receive()
          assert(back.isInstanceOf[Binary] && java.util.Arrays.equals(back.asInstanceOf[Binary].bytes, bytes), size)
        // Sent from several futures at once, each arrives whole.
        val senders = (1 to 8).map(n => Future(for i <- 1 to 20 do socket.sendText(s"$n:" + n.toString * (i * 200))))
        val echoes = (1 to 160).map(_ => socket.receive().asInstanceOf[Text].text).toList
        senders.foreach(_.await)
        assert(echoes.forall(echo => echo.drop(2).forall(_ == echo.head)), "a message was mixed with another")
        assertEquals(echoes.groupBy(_.head).map((n, all) => n -> all.size), (1 to 8).map(n => s"$n".head -> 20).toMap)
        // A ping is answered while the socket is read, and the answer passed over.
        socket.ping("are you there".getBytes)
        socket.sendText("after the ping")
        val after = socket.receive()
        assertEquals(after, Text("after the ping"))
        if second then
          // The socket is a stream of the connection, which goes on carrying requests, and other sockets, meanwhile.
          val scheme = if secure then "https" else "http"
          val authority = at.drop(at.indexOf("://") + 3)
          val hello = Scope:
            val response = client.send(HttpRequest("GET", scheme, authority, "/hello", Nil, HttpBody.Empty))
            new String(Http1.all(response.body), "UTF-8")
          assertEquals(hello, "not a socket")
          val other = Scope:
            val another = WebSocket.connect(client, s"$at/echo")
            another.receive()
          assertEquals(other, Text("speaking nothing in particular"))
          socket.sendText("after the others")
          val still = socket.receive()
          assertEquals(still, Text("after the others"))
        // The server closes, with its own code, when it is told to.
        socket.sendText("bye")
        val end = socket.receive()
        assertEquals(end, null)
        assertEquals(socket.closedWith, Some((4000, "you said bye")))
      }
      // With no protocol asked for, there is none, and the scope's end closes the socket.
      val plain = Scope:
        val socket = WebSocket.connect(client, s"$at/echo")
        socket.receive()
      assertEquals(plain, Text("speaking nothing in particular"))
      // What does not agree to a socket is refused by what it answered.
      for (target, status) <- List("/hello" -> 200, "/nowhere" -> 404) do
        val refused = Scope:
          try
            WebSocket.connect(client, s"$at$target")
            0
          catch
            case e: HttpException => e.status
        // Over HTTP/2 an answer that all is well would be that the stream is the socket's: it is not sent as one.
        assertEquals(refused, if second && status == 200 then 501 else status, target)
      // And the server goes on answering what is not for a socket, and refuses what is not one properly asked for.
      val scheme = if secure then "https" else "http"
      val authority = at.drop(at.indexOf("://") + 3)
      def get(target: String, headers: Header*) = Scope:
        val response = client.send(HttpRequest("GET", scheme, authority, target, headers, HttpBody.Empty))
        (response.status, new String(Http1.all(response.body), "UTF-8"))
      val hello = get("/hello")
      assertEquals(hello, (200, "not a socket"))
      val noKey = get("/echo")
      assertEquals(noKey._1, 400)
      val old = get(
        "/echo",
        Header("Upgrade", "websocket"),
        Header("Sec-WebSocket-Key", "x"),
        Header("Sec-WebSocket-Version", "8")
      )
      // Over HTTP/2 a request has no such header to ask with: it is not one for a socket at all.
      assertEquals(old._1, if second then 400 else 426)
      // And all of it went over one connection, where a connection carries many things at once.
      if second then assertEquals(client.opened, 1)
      serving.cancel()
    }

  test("a client and a server speak over a web socket: text and bytes of every length, pings, and the close") {
    Io.run(using backend)(exchanges(secure = false))
  }

  test("a client and a server speak over a web socket, over a connection that is secured") {
    Io.run(using backend)(exchanges(secure = true))
  }

  test("a web socket is a stream of a connection that speaks HTTP/2, where the server was known to speak it") {
    Io.run(using backend)(exchanges(secure = false, second = true))
  }

  test("a web socket is a stream of a connection that speaks HTTP/2, agreed on as it was secured") {
    Io.run(using backend)(exchanges(secure = true, second = true))
  }

  test("a stream is asked for as a web socket's with CONNECT, and a connection is not") {
    Io.run(using backend):
      Scope:
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val serving = Future(HttpServer.serve(listener, handler))
        val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
        // Over HTTP/1.1, CONNECT with the header that asks for a socket is not a way to ask for one.
        val first = HttpClient(settings = HttpClient.Settings(http2 = false))
        val asked = Scope:
          val headers = Seq(Header("Upgrade", "websocket"), Header("Sec-WebSocket-Version", "13"))
          first.upgrade(HttpRequest("CONNECT", "http", authority, "/echo", headers, HttpBody.Empty), "websocket").head
        assertEquals(asked.status, 400)
        // Over HTTP/2, a protocol the handler does not speak is refused by what it answers, the connection as it was.
        val second = HttpClient(settings = HttpClient.Settings(priorKnowledge = true))
        val other = Scope:
          second.upgrade(HttpRequest("GET", "http", authority, "/echo", Nil, HttpBody.Empty), "other").head
        assertEquals(other.status, 400)
        val socket = Scope:
          val socket = WebSocket.connect(second, s"ws://$authority/echo")
          socket.receive()
        assertEquals(socket, Text("speaking nothing in particular"))
        assertEquals(second.opened, 1)
        serving.cancel()
  }

  test("a server that lets no stream be asked for as a web socket's is asked over a connection of the socket's own") {
    Io.run(using backend):
      Scope:
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val serving =
          Future(HttpServer.serve(listener, handler, settings = HttpServer.Settings(http2Protocols = false)))
        val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
        val client = HttpClient(settings = HttpClient.Settings(priorKnowledge = true))
        val greeting = Scope:
          val socket = WebSocket.connect(client, s"ws://$authority/echo")
          val greeting = socket.receive()
          // The requests beside it go over the connection that speaks HTTP/2, as they did.
          val response = client.send(HttpRequest("GET", "http", authority, "/hello", Nil, HttpBody.Empty))
          assertEquals(new String(Http1.all(response.body), "UTF-8"), "not a socket")
          greeting
        assertEquals(greeting, Text("speaking nothing in particular"))
        assertEquals(client.opened, 2)
        serving.cancel()
  }

  test("a stream that is a web socket's waits for what is read of it as long as it is told, and is then as it was") {
    Io.run(using backend):
      Scope:
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val serving = Future(HttpServer.serve(listener, handler))
        val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
        val client = HttpClient(settings = HttpClient.Settings(priorKnowledge = true))
        Scope:
          val headers = Seq(Header("Sec-WebSocket-Version", "13"))
          val asked =
            client.upgrade(HttpRequest("GET", "http", authority, "/echo", headers, HttpBody.Empty), "websocket")
          assertEquals(asked.head.status, 101)
          assert(asked.stream, "a stream of the connection")
          val stream = asked.connection
          // The server's greeting, and then nothing, which is waited for no longer than was said.
          stream.readWithin(150.millis)
          val greeting = stream.readOrNull()
          assert(greeting != null && greeting.size > 0)
          val began = System.nanoTime()
          val late =
            try
              stream.readOrNull()
              false
            catch case _: TimeoutException => true
          val waited = (System.nanoTime() - began) / 1000000
          assert(late, "a read with nothing to read came back")
          assert(waited >= 100 && waited < 5000, s"waited $waited ms")
          // And until when was said, where it is a time and not a length of it.
          stream.readWithin(null)
          stream.readUntil(System.nanoTime() + 150.millis.toNanos)
          val later =
            try
              stream.readOrNull()
              false
            catch case _: TimeoutException => true
          assert(later, "a read with nothing to read came back, before the time it had until")
          // The stream is as it was, and so is the connection.
          stream.readUntil(Long.MaxValue)
          val socket = new WebSocket(stream, client = true, None, 1 << 20)
          socket.sendText("still here")
          val echoed = socket.receive()
          assertEquals(echoed, Text("still here"))
          val response = client.send(HttpRequest("GET", "http", authority, "/hello", Nil, HttpBody.Empty))
          assertEquals(new String(Http1.all(response.body), "UTF-8"), "not a socket")
        assertEquals(client.opened, 1)
        serving.cancel()
  }

  test("a connection opened to find that a server speaks HTTP/1.1 is the web socket's, and one that was kept is not") {
    Io.run(using backend):
      Scope:
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val serving = Future(HttpServer.serve(listener, handler, Tls.server(TlsFixtures.localhost)))
        val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
        // It offers HTTP/2 as its connections are secured, to a server that takes none of what is offered.
        val client = HttpClient(TlsFixtures.trusting)
        Scope:
          val socket = WebSocket.connect(client, s"wss://$authority/echo")
          val greeting = socket.receive()
          assertEquals(greeting, Text("speaking nothing in particular"))
          assertEquals(client.opened, 1)
          // A request beside it has a connection of its own, which is kept when it is done.
          val hello = Scope:
            val response = client.send(HttpRequest("GET", "https", authority, "/hello", Nil, HttpBody.Empty))
            new String(Http1.all(response.body), "UTF-8")
          assertEquals(hello, "not a socket")
          assertEquals(client.opened, 2)
        // The one that was kept is left for requests: the server may have closed it since, which a socket cannot tell.
        Scope:
          val socket = WebSocket.connect(client, s"wss://$authority/echo")
          val greeting = socket.receive()
          assertEquals(greeting, Text("speaking nothing in particular"))
        assertEquals(client.opened, 3)
        val after = Scope:
          val response = client.send(HttpRequest("GET", "https", authority, "/hello", Nil, HttpBody.Empty))
          new String(Http1.all(response.body), "UTF-8")
        assertEquals(after, "not a socket")
        assertEquals(client.opened, 3)
        serving.cancel()
  }
