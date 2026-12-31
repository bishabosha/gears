package gears.async.http

import gears.async.Async
import gears.async.Future
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.net.Connection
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

  /** A socket over `connection`, for as long as the scope. */
  private def opened(
      connection: Connection,
      client: Boolean,
      protocol: Option[String],
      maxMessage: Int,
      deflate: WebSocket.Deflate | Null = null
  )(using Scope, Async): WebSocket =
    Scope.open(new WebSocket(connection, client, protocol, maxMessage, Compressed.windowed(), deflate))

  private def inScope(body: (Io[backend.Interface], Async.Spawn, Scope) ?=> Unit): Unit =
    Io.run(using backend)(Scope(body))

  private def shown(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xff}%02x").mkString

  test("the answer to a client's key is the one the protocol gives, and SHA-1 is SHA-1") {
    assertEquals(WebSocket.acceptKey("dGhlIHNhbXBsZSBub25jZQ=="), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
    assertEquals(shown(WebSocket.sha1("abc".getBytes)), "a9993e364706816aba3e25717850c26c9cd0d89d")
    assertEquals(shown(WebSocket.sha1(Array.emptyByteArray)), "da39a3ee5e6b4b0d3255bfef95601890afd80709")
    // Longer than a block, and of a length that leaves no room for the end in its last.
    assertEquals(shown(WebSocket.sha1(("a" * 119).getBytes)), "ee971065aaa017e0632a8ca6c77bb3bf8b1dfc56")
  }

  test("frames are read as the protocol writes them: masked, in pieces, with a ping between, and the close") {
    inScope:
      val (ours, theirs) = pair()
      val socket = opened(ours, client = false, None, 1 << 20)
      def arrives(frames: String): Unit = theirs.write(Bytes.wrap(hex(frames)))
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
      frame.foreach(b => theirs.write(Bytes.wrap(Array(b))))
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

  test("a long frame is whole however it was cut, with what follows it, and after a reader that was cancelled") {
    inScope:
      val long = Array.tabulate[Byte](40_000)(i => (i * 31 % 251).toByte)
      val mask = hex("37fa213d")
      val masked = Array.tabulate[Byte](long.length)(i => (long(i) ^ mask(i % 4)).toByte)
      val frame = hex("82 fe 9c40") ++ mask ++ masked
      val sent = frame ++ hex("81 82 00000000 6869") ++ frame ++ hex("81 82 00000000 6f6b")
      // In pieces that end within a head, at its end, within the bytes, and in the frame after.
      for size <- List(3, 8, 5_007, 5_008, 39_999, 40_009, sent.length) do
        val (ours, theirs) = pair()
        val socket = opened(ours, client = false, None, 1 << 20)
        val writing = Future(sent.grouped(size).foreach(piece => theirs.write(Bytes.wrap(piece))))
        for after <- List("hi", "ok") do
          val bytes = socket.receive()
          assert(java.util.Arrays.equals(bytes.asInstanceOf[Binary].bytes, long), s"cut at every $size")
          val next = socket.receive()
          assertEquals(next, Text(after))
        writing.await
      // One that ends part of the way.
      for size <- List(100, 10_000) do
        val (ours, theirs) = pair()
        val socket = opened(ours, client = false, None, 1 << 20)
        theirs.write(Bytes.wrap(frame.take(size)))
        theirs.endOfOutput()
        val failure = intercept[WebSocketException](socket.frames.runToList)
        assertEquals(failure.code, 1006)
      // A reader that is cancelled part of the way leaves what has come to the next.
      val (ours, theirs) = pair()
      val socket = opened(ours, client = false, None, 1 << 20)
      theirs.write(Bytes.wrap(frame.take(20_000)))
      val first = Future(socket.receive())
      gears.async.AsyncOperations.sleep(50)
      first.cancel()
      val cancelled = first.awaitResult
      assert(cancelled.isFailure)
      theirs.write(Bytes.wrap(frame.drop(20_000)))
      val bytes = socket.receive()
      assert(java.util.Arrays.equals(bytes.asInstanceOf[Binary].bytes, long))
  }

  test("the frames of a socket are a stream of them as they came, and its messages are made of that stream") {
    inScope:
      // A message in two pieces with a ping between them, a whole one, cut anywhere, and then the connection's end.
      val sent = hex("01 83 00000000 48656c") ++ hex("89 81 00000000 21") ++ hex("80 82 00000000 6c6f") ++
        hex("82 81 00000000 07")
      locally:
        val (ours, theirs) = pair()
        val socket = opened(ours, client = false, None, 1 << 20)
        sent.grouped(5).foreach(piece => theirs.write(Bytes.wrap(piece)))
        theirs.endOfOutput()
        val frames = socket.frames.map(frame => (frame.last, frame.kind, shown(frame.payload))).runToList
        assertEquals(frames, List((false, 1, "48656c"), (true, 9, "21"), (true, 0, "6c6f"), (true, 2, "07")))
      locally:
        val (ours, theirs) = pair()
        val socket = opened(ours, client = false, None, 1 << 20)
        sent.grouped(3).foreach(piece => theirs.write(Bytes.wrap(piece)))
        theirs.write(Bytes.wrap(hex("88 82 00000000 03e8")))
        val messages = socket.messages.runToList
        assertEquals(messages.size, 2)
        assertEquals(messages.head, Text("Hello"))
        assert(java.util.Arrays.equals(messages(1).asInstanceOf[Binary].bytes, Array[Byte](7)))
        assertEquals(socket.closedWith, Some((1000, "")))
        // The ping was answered, and the close.
        val answered = shown(theirs.readOrNull().nn.toArray) + shown(theirs.readOrNull().nn.toArray)
        assert(answered.startsWith("8a0121"), answered)
      locally:
        // A connection that ends with no close fails the stream of messages.
        val (ours, theirs) = pair()
        val socket = opened(ours, client = false, None, 1 << 20)
        theirs.write(Bytes.wrap(hex("82 81 00000000 07")))
        theirs.endOfOutput()
        val failure = intercept[WebSocketException](socket.messages.runToList)
        assertEquals(failure.code, 1006)
  }

  test("a frame whose writer is cancelled half way is the last: what is sent after it fails, and is not written") {
    inScope:
      val (ours, theirs) = pair()
      val reached = Future.Promise[Unit]()
      // Half of the first frame is written, and the rest waits for ever.
      val halved = new gears.async.streams.net.Connection:
        @volatile private var first = true
        def readOrNull()(using Async): gears.async.streams.Bytes | Null = ours.readOrNull()
        def write(bytes: gears.async.streams.Bytes)(using Async): Unit =
          if first then
            first = false
            val all = bytes.toArray
            ours.write(Bytes.wrap(all.take(all.length / 2)))
            reached.complete(scala.util.Success(()))
            Future.Promise[Unit]().asFuture.await
          else ours.write(bytes)
        def endOfOutput()(using Async): Unit = ours.endOfOutput()
        def abandon(): Unit = ()
        def reset(): Unit = ()
        def localAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = ours.localAddress
        def peerAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = ours.peerAddress
        def readWithin(limit: FiniteDuration | Null): Unit = ()
        def readUntil(nanoTime: Long): Unit = ()
        def writeWithin(limit: FiniteDuration | Null): Unit = ()
      val socket = opened(halved, client = false, None, 1 << 20)
      val sending = Future(socket.sendText("a message that is cut in two"))
      reached.asFuture.await
      sending.cancel()
      sending.awaitResult
      val before = ours.written
      val after = scala.util.Try(socket.sendText("after it"))
      assert(after.failed.toOption.exists(_.isInstanceOf[java.io.IOException]), s"what was sent after: $after")
      val pinged = scala.util.Try(socket.ping())
      assert(pinged.isFailure, s"a ping after: $pinged")
      assertEquals(ours.written, before, "nothing was written after the frame that was cut")
  }

  test("no message follows the close, of those being sent as the socket is closed") {
    // On the threads of gears' own, and not a backend's: the senders and what closes the socket are to run at once.
    import gears.async.default.given
    Async.fromSync:
      for round <- 1 to 300 do
        Scope:
          val (ours, theirs) = pair()
          val socket = opened(ours, client = false, None, 1 << 20)
          val begun = Future.Promise[Unit]()
          val sending = List.fill(4)(Future {
            val failed = scala.util.Try:
              while true do
                socket.sendBinary(Array[Byte](7))
                begun.complete(scala.util.Success(()))
                gears.async.AsyncOperations.`yield`() // where there is one thread, to what closes it
            failed.failed.get
          })
          begun.asFuture.await
          socket.close()
          for sender <- sending do
            val failure = sender.await
            assert(failure.isInstanceOf[WebSocketException], s"what a send after the close came to: $failure")
          ours.endOfOutput()
          val sent = shown(theirs.reads.runToList.flatMap(_.toArray).toArray)
          assert(sent.endsWith("880203e8"), s"round $round: ${sent.drop(sent.indexOf("880203e8"))}")
  }

  test("a socket that was released compresses nothing and reads nothing compressed") {
    Io.run(using backend):
      for keeps <- List(true, false) do
        val (ours, theirs) = pair()
        val socket = Scope:
          val socket = opened(ours, client = true, None, 1 << 20, deflating(keeps, keeps))
          theirs.write(Bytes.wrap(hex("c1 07 f248cdc9c90700")))
          val before = socket.receive()
          assertEquals(before, Text("Hello"))
          socket.sendText("said again and again, " * 20)
          socket // kept past its scope, as code whose captures are not checked can
        val sent = scala.util.Try(socket.sendText("said again and again, " * 20))
        assert(sent.failed.toOption.exists(_.isInstanceOf[java.io.IOException]), s"sent after ($keeps): $sent")
        theirs.write(Bytes.wrap(hex("c1 07 f248cdc9c90700")))
        val read = scala.util.Try(socket.receive())
        assert(read.failed.toOption.exists(_.isInstanceOf[java.io.IOException]), s"read after ($keeps): $read")
  }

  // With nothing being sent as it is released, and with a message that has been waiting since before.
  for sending <- List(false, true) do
    test(s"a socket is released also where the other end takes nothing, a message being sent: $sending") {
      Io.run(using backend)(releasedUntaken(sending))
    }

  private def releasedUntaken(sending: Boolean)(using Io[backend.Interface], Async.Spawn): Unit =
    val gone = Future.Promise[Unit]()
    val waits = Future.Promise[Unit]()
    // A write waits for ever, unless it is given a time: it is then over, as if that had passed.
    val full = new Connection:
      private var limit: FiniteDuration | Null = null
      def readOrNull()(using Async): gears.async.streams.Bytes | Null = null
      def write(bytes: gears.async.streams.Bytes)(using Async): Unit =
        if limit != null then throw new TimeoutException(s"nothing taken within $limit")
        else
          waits.complete(scala.util.Success(()))
          gone.asFuture.await
      def endOfOutput()(using Async): Unit = ()
      def abandon(): Unit = ()
      def reset(): Unit = ()
      def localAddress = gears.async.io.UnixAddress("")
      def peerAddress = gears.async.io.UnixAddress("")
      def readWithin(limit: FiniteDuration | Null): Unit = ()
      def readUntil(nanoTime: Long): Unit = ()
      def writeWithin(limit: FiniteDuration | Null): Unit = this.limit = limit
    // Of this, and not of the scope: it goes on after it.
    def send(socket: WebSocket): Unit =
      Future(scala.util.Try(socket.sendText("not taken"))): Unit
    val released = Future(Scope:
      val socket = opened(full, client = false, None, 1 << 20)
      if sending then
        send(socket)
        waits.asFuture.await)
    val until = System.nanoTime() + 2.seconds.toNanos
    while released.poll().isEmpty && System.nanoTime() < until do summon[gears.async.AsyncOperations].sleep(1)
    val outcome = released.poll()
    gone.complete(scala.util.Success(())) // or this would wait for it
    assertEquals(outcome, Some(scala.util.Success(())))

  /** A connection whose peer takes a write after `after`, where it is given that long, or never, with `null`. */
  private final class Slow(after: FiniteDuration | Null) extends Connection:
    val waits = Future.Promise[Unit]()
    @volatile var taken = Array.emptyByteArray
    @volatile private var limit: FiniteDuration | Null = null
    def readOrNull()(using Async): gears.async.streams.Bytes | Null = null
    def write(bytes: gears.async.streams.Bytes)(using Async): Unit =
      val allowed = limit
      if after == null then
        waits.complete(scala.util.Success(()))
        Future.Promise[Unit]().asFuture.await
      else if allowed != null && allowed < after then throw new TimeoutException(s"nothing taken within $allowed")
      else taken = taken ++ bytes.toArray
    def endOfOutput()(using Async): Unit = ()
    def abandon(): Unit = ()
    def reset(): Unit = ()
    def localAddress = gears.async.io.UnixAddress("")
    def peerAddress = gears.async.io.UnixAddress("")
    def readWithin(limit: FiniteDuration | Null): Unit = ()
    def readUntil(nanoTime: Long): Unit = ()
    def writeWithin(limit: FiniteDuration | Null): Unit = this.limit = limit
    override private[async] def writeLimit: FiniteDuration | Null = limit

  test(
    "a socket that is released gives its peer the time writes have to take the close, and 2 s where they have none"
  ) {
    Io.run(using backend):
      // The peer takes it after 3 s, which nothing here waits for.
      for (limit, told) <- List[(FiniteDuration | Null, String)]((30.seconds, "880203e8"), (null, "")) do
        val slow = new Slow(3.seconds)
        slow.writeWithin(limit)
        Scope(opened(slow, client = false, None, 1 << 20)): Unit
        assertEquals(shown(slow.taken), told, s"given $limit")
  }

  test("a server that is stopped as it closes a socket does not wait for a client that takes nothing") {
    Io.run(using backend):
      val stuck = new Slow(null)
      stuck.writeWithin(60.seconds)
      val headers = Seq(
        Header("Connection", "Upgrade"),
        Header("Upgrade", "websocket"),
        Header("Sec-WebSocket-Version", "13"),
        Header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
      )
      val request = HttpRequest("GET", "http", "localhost", "/", headers, HttpBody.Empty)
      val run = WebSocket.accept(request)(_ => ()).body match
        case HttpBody.Upgrade(run) => run
        case other                 => fail(s"not agreed to: $other")
      val serving = Future(run(stuck, summon[Async]))
      stuck.waits.asFuture.await
      serving.cancel()
      val until = System.nanoTime() + 5.seconds.toNanos
      while serving.poll().isEmpty && System.nanoTime() < until do summon[gears.async.AsyncOperations].sleep(1)
      val over = serving.poll().nonEmpty
      assert(over, "it is over")
  }

  test("a client's socket is written to within its `writeTimeout`, whichever connection it is over") {
    Io.run(using backend):
      // Not secured and secured, speaking HTTP/1.1 and HTTP/2.
      for secure <- List(false, true); second <- List(false, true) do
        Scope:
          val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
          val tls =
            if second then TlsFixtures.localhost.protocols("h2", "http/1.1") else TlsFixtures.localhost
          val serving = Future(HttpServer.serve(listener, handler, if secure then Tls.server(tls) else null))
          val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
          val settings = HttpClient.Settings(priorKnowledge = second && !secure, writeTimeout = 30.seconds)
          val client = HttpClient(TlsFixtures.trusting, settings = settings)
          val scheme = if secure then "https" else "http"
          val asked = HttpRequest(
            "GET",
            scheme,
            authority,
            "/echo",
            Seq(Header("Sec-WebSocket-Version", "13")),
            HttpBody.Empty
          )
          val limit = Scope:
            val key = Seq(Header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="))
            val upgraded = client.upgrade(asked, "websocket", key)
            assertEquals((upgraded.head.status, upgraded.stream), (101, second))
            upgraded.connection.writeLimit
          serving.cancel()
          assertEquals(limit, 30.seconds: FiniteDuration | Null, s"secured: $secure, HTTP/2: $second")
  }

  test("a socket is released once what is being compressed has been, and not under it") {
    import gears.async.default.given
    Async.fromSync:
      // Over the largest window, and over a smaller one where the platform writes over one.
      for bits <- if Zlib.windows then List(15, 9) else List(15); _ <- 1 to 50 do
        val (ours, _) = pair()
        val late = summon[Async.Spawn]
        val sending = Scope:
          val socket = opened(ours, client = false, None, 1 << 20, new WebSocket.Deflate(true, true, "", bits))
          val begun = Future.Promise[Unit]()
          val said = "said again and again, " * 2000
          val sending = Future {
            val failed = scala.util.Try:
              while true do
                socket.sendText(said)
                begun.complete(scala.util.Success(()))
                gears.async.AsyncOperations.`yield`()
            failed.failed.get
          }(using late, late)
          begun.asFuture.await
          sending
        val failure = sending.await
        assert(failure.isInstanceOf[java.io.IOException], s"what a send after the release came to: $failure")
  }

  test("pings and pongs are given to whoever asks to see them, between messages and within one, answered or not") {
    inScope:
      val (ours, theirs) = pair()
      val socket = opened(ours, client = false, None, 1 << 20)
      def arrives(frames: String): Unit = theirs.write(Bytes.wrap(hex(frames)))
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
    inScope:
      def refused(frames: String, client: Boolean = false): (Int, String) =
        val (ours, theirs) = pair()
        val socket = opened(ours, client, None, 1000)
        theirs.write(Bytes.wrap(hex(frames)))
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

  private def deflating(keepsSending: Boolean = true, keepsReceiving: Boolean = true) =
    new WebSocket.Deflate(keepsSending, keepsReceiving, "permessage-deflate")

  test("compressed messages are read as the protocol writes them: whole, in pieces, and over one window or anew") {
    inScope:
      val (ours, theirs) = pair()
      val socket = opened(ours, client = true, None, 1 << 20, deflating())
      def arrives(frames: String): Unit = theirs.write(Bytes.wrap(hex(frames)))
      // The protocol's own examples (RFC 7692, 7.2.3): "Hello", then "Hello" again as the window has it.
      arrives("c1 07 f248cdc9c90700")
      assertEquals(socket.receive(), Text("Hello"))
      arrives("c1 05 f200110000")
      assertEquals(socket.receive(), Text("Hello"))
      // In two pieces, the mark on the first alone, with a ping between; and one that is not compressed.
      arrives("41 03 f248cd")
      arrives("89 00")
      arrives("80 04 c9c90700")
      assertEquals(socket.receive(), Text("Hello"))
      arrives("81 05 48656c6c6f")
      assertEquals(socket.receive(), Text("Hello"))
      // A block that says it is the last, and one that is stored and not compressed.
      arrives("c1 08 f348cdc9c9070000")
      assertEquals(socket.receive(), Text("Hello"))
      arrives("c1 0b 000500faff48656c6c6f00")
      assertEquals(socket.receive(), Text("Hello"))
      // A window that is not kept: each message is read without the one before.
      val (alone, other) = pair()
      val anew = opened(alone, client = true, None, 1 << 20, deflating(keepsReceiving = false))
      other.write(Bytes.wrap(hex("c1 07 f248cdc9c90700")))
      assertEquals(anew.receive(), Text("Hello"))
      other.write(Bytes.wrap(hex("c1 07 f248cdc9c90700")))
      assertEquals(anew.receive(), Text("Hello"))
  }

  test("messages are sent compressed where that was agreed, each end reading what the other sent") {
    inScope:
      for (keeps, client) <- List((true, false), (false, false), (true, true), (false, true)) do
        val (near, far) = pair()
        val sender = opened(near, client, None, 1 << 22, deflating(keepsSending = keeps))
        val reader = opened(far, !client, None, 1 << 22, deflating(keepsReceiving = keeps))
        val text = "a web socket's message, said more than once. " * 40
        val bytes = Array.tabulate[Byte](300_000)(i => (i * 31 % 251).toByte)
        val sending = Future:
          sender.sendText(text)
          sender.sendText(text) // which the window has, where it is kept
          sender.sendText("short") // and is sent as it is
          sender.sendBinary(bytes)
          sender.sendText("")
          sender.sendText(text)
        assertEquals(reader.receive(), Text(text))
        assertEquals(reader.receive(), Text(text))
        assertEquals(reader.receive(), Text("short"))
        val got = reader.receive()
        assert(got.isInstanceOf[Binary] && java.util.Arrays.equals(got.asInstanceOf[Binary].bytes, bytes), s"$keeps")
        assertEquals(reader.receive(), Text(""))
        assertEquals(reader.receive(), Text(text))
        sending.await
      // Over a smaller window, where the platform writes over one: read by an end whose own is the largest.
      for bits <- (if Zlib.windows then List(9, 10, 12) else Nil); client <- List(false, true) do
        val (near, far) = pair()
        val sender = opened(near, client, None, 1 << 22, new WebSocket.Deflate(true, true, "", bits))
        val reader = opened(far, !client, None, 1 << 22, deflating())
        // Longer than the window, and repeating from further back than it reaches.
        val noise = new scala.util.Random(bits)
        val text = Seq.fill(3)(Seq.fill(3000)(noise.alphanumeric.head).mkString).mkString * 3
        val sending = Future:
          sender.sendText(text)
          sender.sendText(text)
        assertEquals(reader.receive(), Text(text), s"a window of $bits bits")
        assertEquals(reader.receive(), Text(text), s"a window of $bits bits, again")
        sending.await
      // What is written: marked and shorter than it was, the second shorter still, and a short one as it is.
      val (ours, theirs) = pair()
      val socket = opened(ours, client = false, None, 1 << 20, deflating())
      val said = "said again and again, " * 20
      socket.sendText(said)
      val first = theirs.readOrNull().nn.toArray
      socket.sendText(said)
      val second = theirs.readOrNull().nn.toArray
      assert((first(0) & 0xff) == 0xc1 && first.length < said.length / 2, shown(first.take(4)))
      assert((second(0) & 0xff) == 0xc1 && second.length < first.length, s"${second.length} after ${first.length}")
      socket.sendText("Hello")
      assertEquals(shown(theirs.readOrNull().nn.toArray), "810548656c6c6f")
  }

  test("what is compressed and is not what it says, or comes to too much, ends the socket") {
    inScope:
      def refused(frames: Array[Byte], most: Int = 1 << 20, agreed: Boolean = true): Int =
        val (ours, theirs) = pair()
        val socket = opened(ours, client = true, None, most, if agreed then deflating() else null)
        theirs.write(Bytes.wrap(frames))
        intercept[WebSocketException](socket.receive()).code
      assertEquals(refused(hex("c1 07 f248cdc9c90700"), agreed = false), 1002, "marked, and nothing was agreed")
      assertEquals(refused(hex("01 03 f248cd c0 04 c9c90700")), 1002, "marked on a piece that is not the first")
      assertEquals(refused(hex("c9 00")), 1002, "a ping that is marked")
      assertEquals(refused(hex("c1 05 ffffffffff")), 1007, "not deflate")
      // A megabyte of zeros is a kilobyte compressed: it is told by what it comes to, and not made first.
      val (near, far) = pair()
      val sender = opened(near, client = false, None, 1 << 22, deflating())
      val sending = Future(sender.sendBinary(new Array[Byte](1 << 20)))
      val reader = opened(far, client = true, None, 64 * 1024, deflating())
      assertEquals(intercept[WebSocketException](reader.receive()).code, 1009)
      sending.awaitResult
  }

  test("compressing is agreed on by what is offered and what can be met, and by nothing that was not offered") {
    def met(windows: Boolean, extensions: String*): Option[(Boolean, Boolean, String, Int)] =
      val headers = extensions.map(Header("Sec-WebSocket-Extensions", _))
      val made = WebSocket.agreed(HttpRequest("GET", "http", "localhost", "/", headers, HttpBody.Empty), windows)
      Option(made).map(d => (d.keepsSending, d.keepsReceiving, d.answer, d.bits))
    def offered(extensions: String*): Option[(Boolean, Boolean, String)] =
      met(windows = false, extensions*).map(d => (d(0), d(1), d(2)))
    // Where a smaller window can be had the server is one that has it, of 9 bits to 15, and says so.
    assertEquals(
      met(true, "permessage-deflate; server_max_window_bits=10"),
      Some((true, true, "permessage-deflate; server_max_window_bits=10", 10))
    )
    assertEquals(met(true, "permessage-deflate; server_max_window_bits=15").map(_(2)), Some("permessage-deflate"))
    assertEquals(met(true, "permessage-deflate; server_max_window_bits=8"), None)
    assertEquals(met(true, "permessage-deflate; server_max_window_bits=8", "permessage-deflate").map(_(3)), Some(15))
    assertEquals(met(true, "permessage-deflate; client_max_window_bits=10").map(_(3)), Some(15))
    assertEquals(WebSocket.offer(windows = true), "permessage-deflate; client_max_window_bits")
    assertEquals(WebSocket.offer(windows = false), "permessage-deflate")
    assertEquals(offered(), None)
    assertEquals(offered("permessage-deflate"), Some((true, true, "permessage-deflate")))
    assertEquals(offered("x-other, permessage-deflate; client_max_window_bits").map(_(2)), Some("permessage-deflate"))
    assertEquals(
      offered("permessage-deflate; server_no_context_takeover; client_no_context_takeover"),
      Some((false, false, "permessage-deflate; server_no_context_takeover; client_no_context_takeover"))
    )
    // A window smaller than the only one there is cannot be had: the next offer is met, or none.
    assertEquals(offered("permessage-deflate; server_max_window_bits=10"), None)
    assertEquals(
      offered("permessage-deflate; server_max_window_bits=10", "permessage-deflate; server_max_window_bits=\"15\""),
      Some((true, true, "permessage-deflate"))
    )
    assertEquals(offered("permessage-deflate; unknown"), None)
    assertEquals(offered("permessage-deflate; client_max_window_bits=7"), None)
    assertEquals(offered("permessage-deflate; server_no_context_takeover; server_no_context_takeover"), None)
    def said(windows: Boolean, extensions: String*): Option[Int] =
      val head = ResponseHead(101, extensions.map(Header("Sec-WebSocket-Extensions", _)))
      Option(WebSocket.answered(head, offered = true, windows)).map(_.bits)
    // A client that offered a window of the server's choosing sends over the one it is told, of 9 bits to 15.
    assertEquals(said(true, "permessage-deflate; client_max_window_bits=10"), Some(10))
    assertEquals(said(true, "permessage-deflate"), Some(15))
    intercept[HttpException](said(true, "permessage-deflate; client_max_window_bits=8"))
    intercept[HttpException](said(true, "permessage-deflate; client_max_window_bits"))
    def answered(offering: Boolean, extensions: String*): Option[(Boolean, Boolean)] =
      val head = ResponseHead(101, extensions.map(Header("Sec-WebSocket-Extensions", _)))
      Option(WebSocket.answered(head, offering, windows = false)).map(d => (d.keepsSending, d.keepsReceiving))
    assertEquals(answered(true), None)
    assertEquals(answered(true, "permessage-deflate"), Some((true, true)))
    assertEquals(answered(true, "permessage-deflate; server_max_window_bits=12"), Some((true, true)))
    assertEquals(answered(true, "permessage-deflate; client_no_context_takeover"), Some((false, true)))
    assertEquals(answered(true, "permessage-deflate; server_no_context_takeover"), Some((true, false)))
    intercept[HttpException](answered(false, "permessage-deflate"))
    intercept[HttpException](answered(true, "permessage-deflate; client_max_window_bits=10"))
    intercept[HttpException](answered(true, "x-other"))
    intercept[HttpException](answered(true, "permessage-deflate, permessage-deflate"))
  }

  test("a client and a server compress a web socket's messages where both were asked to, over HTTP/1.1 and HTTP/2") {
    Io.run(using backend):
      def echoing(compress: Boolean): HttpHandler = HttpHandler: request =>
        WebSocket.accept(request.head, compress = compress) { socket =>
          socket.sendText(s"compressed: ${socket.compressed}")
          socket.messages.foreach(socket.send)
        }
      for
        second <- List(false, true)
        (server, asking) <- List((true, true), (true, false), (false, true))
      do
        Scope:
          val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
          val serving = Future(HttpServer.serve(listener, echoing(server)))
          val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
          val client = HttpClient(settings = HttpClient.Settings(priorKnowledge = second))
          Scope:
            val socket = WebSocket.connect(client, s"ws://$authority/", compress = asking)
            val both = server && asking
            assertEquals(socket.compressed, both, s"$second $server $asking")
            assertEquals(socket.receive(), Text(s"compressed: $both"))
            for size <- List(0, 1, 63, 64, 125, 126, 70_000, 1_000_000) do
              val text = ("the same words, " * (size / 16 + 1)).take(size)
              socket.sendText(text)
              assertEquals(socket.receive(), Text(text), s"$size")
              val bytes = Array.tabulate[Byte](size)(i => (i * 7 % 255).toByte)
              socket.sendBinary(bytes)
              val got = socket.receive()
              assert(got.isInstanceOf[Binary] && java.util.Arrays.equals(got.asInstanceOf[Binary].bytes, bytes), size)
          serving.cancel()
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
          val socket = opened(stream, client = true, None, 1 << 20)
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
