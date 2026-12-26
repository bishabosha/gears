package gears.async.http.bench

import gears.async.Async
import gears.async.Future
import gears.async.http.*
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.RegularFiles
import gears.async.io.Resolving
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.tcp

/** What HTTP costs here: a server and a client of this module in one program, over the loopback, each scenario timed.
  * {{{
  * httpBenchJVM/run [--repeat 5] [--scale 1.0] [--scenarios h1-get,h2-get,...]
  * httpBenchNative/run ...                                  (linked for speed: release-fast)
  * httpBenchJS/fullLinkJS, then node --wasm-stack-switching-stack-size=6144 <linked>/main.js ...
  * }}}
  * Each line says a scenario, how much it did and in how long: the last of `--repeat` runs is the one to read, the
  * earlier ones being what warms the program. `--scale` makes every scenario that much longer or shorter.
  *
  * The scenarios with a count are of small messages, and say what one costs (`us/op`); those with a size are of bodies,
  * and say how fast they go (`MB/s`).
  */
object HttpBench:

  private inline val Piece = 16 * 1024
  private val piece: Chunk[Byte] = ByteChunk.wrap(Array.tabulate[Byte](Piece)(i => (i * 31 % 251).toByte))
  private val words: Chunk[Byte] =
    ByteChunk.wrap(("the quick brown fox jumps over the lazy dog, " * 400).take(Piece).getBytes("UTF-8"))
  private val hello = HttpBody.Bytes("hello".getBytes)

  /** `megabytes` of `of`, a piece at a time. */
  private def pieces(megabytes: Int, of: Chunk[Byte] = piece): Stream[Chunk[Byte]] =
    Stream((0 until megabytes * (1 << 20) / Piece)*).map(_ => of)

  private def drained(body: ReceivedBody)(using Async): Long =
    var size = 0L
    var read = body.readOrNull()
    while read != null do
      size += read.size
      read = body.readOrNull()
    size

  private def megabytes(target: String): Int = target.substring(target.lastIndexOf('/') + 1).toInt

  private def handler(using Io[IpStreams & Resolving & RegularFiles], StreamApp.IoSupport): HttpHandler =
    HttpHandler: request =>
      request.target match
        case "/hello"                             => HttpResponse(200, Nil, hello)
        case sized if sized.startsWith("/sized/") =>
          val size = megabytes(sized)
          HttpResponse(200, Nil, HttpBody.Streamed(pieces(size), Some(size.toLong << 20)))
        case chunked if chunked.startsWith("/chunked/") =>
          HttpResponse(200, Nil, HttpBody.Streamed(pieces(megabytes(chunked))))
        case text if text.startsWith("/text/") =>
          HttpResponse(
            200,
            Seq(Header("Content-Type", "text/plain")),
            HttpBody.Streamed(pieces(megabytes(text), words))
          )
        case "/count" => HttpResponse(200, Nil, HttpBody.text(drained(request.body).toString))
        case events if events.startsWith("/events/") =>
          val count = megabytes(events)
          ServerSentEvents.response(
            Stream((1 to count)*).map(n => ServerSentEvent("an event of the stream", id = Some(n.toString)))
          )
        case "/socket"            => WebSocket.accept(request.head)(socket => socket.messages.foreach(socket.send))
        case "/socket-compressed" =>
          WebSocket.accept(request.head, compress = true)(socket => socket.messages.foreach(socket.send))
        case _ => HttpResponse(404)

  private final class Scenario(
      val name: String,
      val run: (Int, HttpClient, HttpClient, HttpClient) => Async.Spawn ?=> (Long, String)
  )

  private def get(
      client: HttpClient,
      authority: String,
      target: String,
      body: HttpBody = HttpBody.Empty,
      method: String = "GET"
  )(using
      Scope,
      Async
  ): HttpResponse[ReceivedBody] =
    client.send(HttpRequest(method, "http", authority, target, Nil, body))

  def run(args: Seq[String])(using
      io: Io[IpStreams & Resolving & RegularFiles],
      support: StreamApp.IoSupport,
      spawn: Async.Spawn
  ): Unit =
    def option(name: String, otherwise: String): String =
      val at = args.indexOf(name)
      if at >= 0 && at + 1 < args.length then args(at + 1) else otherwise
    val repeat = option("--repeat", "5").toInt
    val scale = option("--scale", "1.0").toDouble
    val only = option("--scenarios", "").split(',').filter(_.nonEmpty).toSet
    def scaled(n: Int): Int = math.max(1, (n * scale).toInt)

    Scope:
      val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
      val port = listener.address.asInstanceOf[IpSocketAddress].port
      val at = s"127.0.0.1:$port"
      val serving = Future(HttpServer.serve(listener, ContentEncoding.handler(handler)))

      def gets(client: HttpClient, count: Int)(using Async): Unit =
        var done = 0
        while done < count do
          Scope:
            val response = get(client, at, "/hello")
            if response.status != 200 || drained(response.body) != 5 then throw new IllegalStateException("not hello")
          done += 1

      def together(client: HttpClient, count: Int)(using Async.Spawn): Unit =
        (1 to 16).map(_ => Future(gets(client, count / 16))).foreach(_.await)

      def download(client: HttpClient, target: String, megabytes: Int)(using Async): Unit = Scope:
        val read = drained(get(client, at, s"$target/$megabytes").body)
        if read != megabytes.toLong << 20 then throw new IllegalStateException(s"$read bytes of $target")

      def socket(client: HttpClient, path: String, compress: Boolean, count: Int, message: WebSocketMessage)(using
          Async
      ): Unit = Scope:
        val socket = WebSocket.connect(client, s"ws://$at$path", compress = compress)
        var done = 0
        while done < count do
          socket.send(message)
          if socket.receive() == null then throw new IllegalStateException("the socket closed")
          done += 1
        socket.close()

      val part = MultipartPart(
        Seq(Header("Content-Disposition", "form-data; name=\"file\"; filename=\"a.bin\"")),
        piece.toArray ++ piece.toArray
      )
      val (said, several) = Multipart.body(Seq.fill(32)(part))
      val form = several match
        case HttpBody.Bytes(bytes) => bytes
        case _                     => throw new IllegalStateException("a form that is not bytes")
      val boundary = Multipart.boundary(said.value)
      val headers = Seq(
        Header(":method", "GET"),
        Header(":scheme", "https"),
        Header(":authority", "example.org"),
        Header(":path", "/a/path/that/is/asked/for?with=a&query=too"),
        Header("accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"),
        Header("accept-encoding", "gzip, deflate, br"),
        Header("user-agent", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"),
        Header("cookie", "session=0123456789abcdef0123456789abcdef; theme=dark")
      )

      // What the loopback itself costs, with no HTTP: a hundred bytes there and back, one after another.
      val echoing = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
      val echoAt = echoing.address.asInstanceOf[IpSocketAddress]
      val echoes = Future:
        Scope:
          val connection = echoing.accept()
          var read = connection.readOrNull()
          while read != null do
            connection.write(read)
            read = connection.readOrNull()
      val small = ByteChunk.wrap(new Array[Byte](100))
      val raw = tcp.connect(echoAt)

      val scenarios = List(
        new Scenario(
          "tcp-echo",
          (n, _, _, _) => {
            var done = 0
            while done < n do
              raw.write(small)
              var back = 0
              while back < 100 do back += raw.readOrNull().nn.size
              done += 1
            (n.toLong, "op")
          }
        ),
        new Scenario("h1-get", (n, h1, _, _) => { gets(h1, n); (n.toLong, "op") }),
        new Scenario("h1-get-16", (n, h1, _, _) => { together(h1, n); (n.toLong, "op") }),
        new Scenario("h2-get", (n, _, h2, _) => { gets(h2, n); (n.toLong, "op") }),
        new Scenario("h2-get-16", (n, _, h2, _) => { together(h2, n); (n.toLong, "op") }),
        new Scenario("h1-download", (n, h1, _, _) => { download(h1, "/sized", n); (n.toLong, "MB") }),
        new Scenario("h1-chunked", (n, h1, _, _) => { download(h1, "/chunked", n); (n.toLong, "MB") }),
        new Scenario("h2-download", (n, _, h2, _) => { download(h2, "/sized", n); (n.toLong, "MB") }),
        new Scenario(
          "h1-upload",
          (n, h1, _, _) => {
            Scope(drained(get(h1, at, "/count", HttpBody.Streamed(pieces(n), Some(n.toLong << 20)), "POST").body))
            (n.toLong, "MB")
          }
        ),
        new Scenario(
          "h2-upload",
          (n, _, h2, _) => {
            Scope(drained(get(h2, at, "/count", HttpBody.Streamed(pieces(n)), "POST").body))
            (n.toLong, "MB")
          }
        ),
        new Scenario("gzip-download", (n, _, _, zipped) => { download(zipped, "/text", n); (n.toLong, "MB") }),
        new Scenario(
          "sse",
          (n, h1, _, _) => {
            val seen = Scope(ServerSentEvents.events(get(h1, at, s"/events/$n")).runToList.size)
            if seen != n then throw new IllegalStateException(s"$seen events")
            (n.toLong, "op")
          }
        ),
        new Scenario(
          "ws-small",
          (n, h1, _, _) => {
            socket(h1, "/socket", false, n, WebSocketMessage.Text("a message of a socket " * 4)); (n.toLong, "op")
          }
        ),
        new Scenario(
          "ws-large",
          (n, h1, _, _) => {
            socket(h1, "/socket", false, n, WebSocketMessage.Binary(new Array[Byte](1 << 20)))
            (n.toLong * 2, "MB")
          }
        ),
        new Scenario(
          "ws-compressed",
          (n, h1, _, _) => {
            socket(h1, "/socket-compressed", true, n, WebSocketMessage.Text("a message of a socket, said again. " * 30))
            (n.toLong, "op")
          }
        ),
        new Scenario(
          "multipart",
          (n, _, _, _) => {
            var done = 0
            while done < n do
              if Multipart.parse(form, boundary.get).length != 32 then throw new IllegalStateException("not 32 parts")
              done += 1
            (n.toLong, "MB")
          }
        ),
        new Scenario(
          "hpack",
          (n, _, _, _) => {
            val encoder = new Hpack.Encoder
            val decoder = new Hpack.Decoder
            var done = 0
            while done < n do
              if decoder.decode(encoder.encode(headers)).length != headers.length then
                throw new IllegalStateException("hpack")
              done += 1
            (n.toLong, "op")
          }
        )
      )
      val sizes = Map(
        "tcp-echo" -> 20000,
        "h1-get" -> 20000,
        "h1-get-16" -> 32000,
        "h2-get" -> 20000,
        "h2-get-16" -> 32000,
        "h1-download" -> 512,
        "h1-chunked" -> 512,
        "h2-download" -> 256,
        "h1-upload" -> 512,
        "h2-upload" -> 256,
        "gzip-download" -> 48,
        "sse" -> 200000,
        "ws-small" -> 20000,
        "ws-large" -> 128,
        "ws-compressed" -> 10000,
        "multipart" -> 256,
        "hpack" -> 200000
      )

      Scope:
        val h1 = HttpClient(settings = HttpClient.Settings(http2 = false, kept = 16), compressed = false)
        val h2 = HttpClient(settings = HttpClient.Settings(priorKnowledge = true), compressed = false)
        val zipped = HttpClient(settings = HttpClient.Settings(http2 = false))
        for round <- 1 to repeat; scenario <- scenarios if only.isEmpty || only(scenario.name) do
          val size = scaled(sizes(scenario.name))
          val began = System.nanoTime()
          val (did, unit) = scenario.run(size, h1, h2, zipped)
          val seconds = (System.nanoTime() - began) / 1e9
          val rate =
            if unit == "MB" then f"${did / seconds}%10.1f MB/s" else f"${seconds * 1e6 / did}%10.2f us/op"
          support.console.printLine(f"bench: $round ${scenario.name}%-14s $did%8d $unit%-2s $seconds%7.3f s $rate")
      serving.cancel()
      echoes.cancel()
