package gears.async.http.sttpclient

import gears.async.Async
import gears.async.Future
import gears.async.SyncChannel
import gears.async.http.Http1
import gears.async.http.HttpBody
import gears.async.http.HttpClient
import gears.async.http.HttpException
import gears.async.http.HttpRequest
import gears.async.http.Multipart
import gears.async.http.MultipartPart
import gears.async.http.WebSocket
import gears.async.http.WebSocketMessage
import gears.async.http.direct.BlockingOps
import gears.async.http.direct.Direct
import gears.async.http.direct.DirectMonad
import gears.async.http.direct.GearsStreams
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.RegularFiles
import gears.async.io.Resolving
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.tls.TlsContext

import java.nio.charset.Charset

import sttp.capabilities.Effect
import sttp.capabilities.WebSockets
import sttp.client4.*
import sttp.client4.internal.BodyFromResponseAs
import sttp.client4.internal.SttpFile
import sttp.client4.wrappers.FollowRedirectsBackend
import sttp.client4.ws.GotAWebSocketException
import sttp.client4.ws.NotAWebSocketException
import sttp.model.Header
import sttp.model.Headers
import sttp.model.Part
import sttp.model.ResponseMetadata
import sttp.model.StatusCode
import sttp.monad.MonadError
import sttp.ws.WebSocketClosed
import sttp.ws.WebSocketFrame

/** A backend of sttp's client over an `HttpClient`: a request's `send` is of the effect `Direct`, and a body that is
  * streamed is one of gears' streams (`GearsStreams`).
  * {{{
  * Scope:
  *   val backend = GearsBackend()
  *   val response = basicRequest.get(uri"https://example.org").send(backend)
  * }}}
  * It makes requests and responses of `gears.async.http` out of sttp's, and nothing else. What a request says it
  * accepts compressed is left out, and left to the client under it, which asks for the response compressed and gives
  * its body as it was before (`HttpClient.send`). A body that is a file is read as it is sent, where a file is one of
  * the system's, and whole where it is one of JavaScript's; a body of several parts is sent whole, its parts being
  * text, bytes that are at hand, or files. A response that is kept in a file (`asFile`) is written as it is read, where
  * a file is one of the system's: the file is made, with the directories it is in, or emptied if it is there. Where it
  * is one of JavaScript's it is made in memory, with the name of the one asked for. A response's stream is not handed
  * out to be read after `send` has returned (`asStreamUnsafe`).
  *
  * A request for a web socket (`asWebSocket`, `asWebSocketStream`) is opened with `WebSocket.connect`, and is the
  * socket's for as long as what was given to use it runs: over HTTP/1.1, or as a stream of a connection that speaks
  * HTTP/2. Messages come and go whole, pings are answered and pongs passed over by the socket itself, and a socket is
  * not handed out to be used after `send` has returned (`asWebSocketUnsafe`). Of an answer that is not a socket there
  * is its status, and nothing of its headers or its body. With `compressSockets`, a socket's messages are compressed if
  * the server agrees to (`permessage-deflate`), which the response then says in `Sec-WebSocket-Extensions`.
  */
final class GearsBackend private (client: HttpClient, compressSockets: Boolean)(using
    Io[RegularFiles & BlockingOps],
    StreamApp.IoSupport
) extends WebSocketStreamBackend[Direct, GearsStreams]:

  private val bodies = new GearsBackend.Bodies

  // What sttp says blocks is run as the backend runs what blocks.
  val monad: MonadError[Direct] = DirectMonad.onBackend

  def close(): Direct[Unit] = ()

  def send[T](request: GenericRequest[T, GearsStreams & WebSockets & Effect[Direct]]): Direct[Response[T]] =
    val uri = request.uri
    val host = uri.host.getOrElse(throw new IllegalArgumentException(s"A request is sent to a host: `$uri` has none"))
    val named = if host.contains(':') then s"[$host]" else host
    val path = uri.pathToString
    val query = uri.queryToString
    val authority = uri.port.fold(named)(port => s"$named:$port")
    val target = (if path.isEmpty then "/" else path) + (if query.isEmpty then "" else "?" + query)
    if request.isWebSocket then socket(request, s"${uri.scheme.getOrElse("ws")}://$authority$target")
    else exchange(request, uri.scheme.getOrElse("http"), authority, target)

  /** Opens the web socket `request` asks for, at `url`, and has what the request reads its response as use it. */
  private def socket[T](request: GenericRequest[T, ?], url: String): Direct[Response[T]] =
    // The protocols asked for are the socket's to ask for, and to hold the answer to.
    val protocols = request.headers
      .filter(_.name.equalsIgnoreCase("Sec-WebSocket-Protocol"))
      .flatMap(_.value.split(',').map(_.trim))
      .filter(_.nonEmpty)
    val headers = request.headers
      .filterNot(h => h.name.equalsIgnoreCase("Accept-Encoding") || h.name.equalsIgnoreCase("Sec-WebSocket-Protocol"))
      .map(header => gears.async.http.Header(header.name, header.value))
    Scope {
      val opened: WebSocket | Int =
        try WebSocket.connect(client, url, protocols, headers, compress = compressSockets)
        catch case refused: HttpException => refused.status
      opened match
        case opened: WebSocket =>
          val status = GearsBackend.Opened
          val said = opened.protocol.map(Header("Sec-WebSocket-Protocol", _)).toList ++
            (if opened.compressed then List(Header("Sec-WebSocket-Extensions", "permessage-deflate")) else Nil)
          val read = bodies(request.response, ResponseMetadata(status, "", said), Right(opened))
          Response(read, status, "", said, Nil, request.onlyMetadata)
        case refused: Int =>
          // Not a socket: what the request makes of an answer that is none, which is given as its status alone.
          val status = StatusCode(refused)
          val nothing = Http1.bytes(Array.emptyByteArray)
          val read = bodies(request.response, ResponseMetadata(status, "", Nil), Left(nothing))
          Response(read, status, "", Nil, Nil, request.onlyMetadata)
    }

  private def exchange[T](
      request: GenericRequest[T, ?],
      scheme: String,
      authority: String,
      target: String
  ): Direct[Response[T]] =
    val headers = request.headers
      .filterNot(_.name.equalsIgnoreCase("Accept-Encoding"))
      .map(header => gears.async.http.Header(header.name, header.value))
    def asked(headers: Seq[gears.async.http.Header], body: HttpBody) =
      HttpRequest(request.method.method, scheme, authority, target, headers, body)
    Scope {
      val sent = request.body match
        // A file is read as it is sent, and is open until the response has been read.
        case FileBody(file, _)         => asked(headers, PlatformFiles.sent(file))
        case several: MultipartBody[?] =>
          // Of several parts: made whole, and its kind said with what is between them, which only the body knows.
          val kind = headers.find(_.name.equalsIgnoreCase("Content-Type")).map(_.value.takeWhile(_ != ';').trim)
          val (said, body) =
            Multipart.body(several.parts.map(part => GearsBackend.part(part)), kind.getOrElse("multipart/form-data"))
          asked(headers.filterNot(_.name.equalsIgnoreCase("Content-Type")) :+ said, body)
        case plain => asked(headers, GearsBackend.body(plain))
      val response = client.send(sent)
      val status = StatusCode(response.status)
      val answered = response.headers.map(header => Header(header.name, header.value))
      val read = bodies(request.response, ResponseMetadata(status, "", answered), Left(response.body))
      Response(read, status, "", answered, Nil, request.onlyMetadata)
    }

object GearsBackend:

  /** What a `GearsBackend` is to sttp: a backend of the effect `Direct`, with gears' streams and web sockets. */
  type Backend = WebSocketStreamBackend[Direct, GearsStreams]

  // sttp's ways of reading a response as a stream or a web socket, with the effect and the kind of stream said once,
  // here: what uses the stream or the socket is gears code, which may suspend, and has it for as long as it runs.

  /** The response's body as a stream, for as long as `use` reads it; or as text, where the request was refused. */
  def asStream[T](
      use: Stream[Chunk[Byte]] => Async ?=> T
  ): StreamResponseAs[Either[String, T], GearsStreams & Effect[Direct]] =
    sttp.client4.asStream[Direct, T, GearsStreams](GearsStreams)(use)

  /** The response's body as a stream, whatever its status. */
  def asStreamAlways[T](use: Stream[Chunk[Byte]] => Async ?=> T): StreamResponseAs[T, GearsStreams & Effect[Direct]] =
    sttp.client4.asStreamAlways[Direct, T, GearsStreams](GearsStreams)(use)

  /** As `asStream`, with `use` told the response's status and headers. */
  def asStreamWithMetadata[T](
      use: (Stream[Chunk[Byte]], ResponseMetadata) => Async ?=> T
  ): StreamResponseAs[Either[String, T], GearsStreams & Effect[Direct]] =
    sttp.client4.asStreamWithMetadata[Direct, T, GearsStreams](GearsStreams)(use)

  /** The response as a web socket, for as long as `use` runs; or text, where the request was refused. */
  def asWebSocket[T](use: sttp.ws.WebSocket[Direct] => Async ?=> T): WebSocketResponseAs[Direct, Either[String, T]] =
    sttp.client4.ws.async.asWebSocket[Direct, T](use)

  /** As `asWebSocket`, with `use` told the response's status and headers. */
  def asWebSocketWithMetadata[T](
      use: (sttp.ws.WebSocket[Direct], ResponseMetadata) => Async ?=> T
  ): WebSocketResponseAs[Direct, Either[String, T]] =
    sttp.client4.ws.async.asWebSocketWithMetadata[Direct, T](use)

  /** A backend over `client`, which follows redirects as sttp's backends do. */
  def apply(client: HttpClient, compressSockets: Boolean)(using
      Io[RegularFiles & BlockingOps],
      StreamApp.IoSupport
  ): WebSocketStreamBackend[Direct, GearsStreams] =
    FollowRedirectsBackend(new GearsBackend(client, compressSockets))

  /** A backend over `client`, whose web sockets are not compressed. */
  def apply(client: HttpClient)(using
      Io[RegularFiles & BlockingOps],
      StreamApp.IoSupport
  ): WebSocketStreamBackend[Direct, GearsStreams] =
    apply(client, compressSockets = false)

  /** A backend over a client of its own, whose secured connections are set up with `context`, by default the platform's
    * own: for as long as the scope it is made in.
    */
  def apply(context: TlsContext = TlsContext.system, compressSockets: Boolean = false)(using
      io: Io[IpStreams & Resolving & RegularFiles & BlockingOps],
      support: StreamApp.IoSupport
  )(using Scope, Async): WebSocketStreamBackend[Direct, GearsStreams] =
    apply(HttpClient(context), compressSockets)

  /** The status sttp takes an answer that is a web socket to have, which is not the same on every platform: 101, and on
    * JavaScript 200, where sttp's own backend is not told of 101. It is asked of sttp, by what `asWebSocket` reads as a
    * socket.
    */
  private val Opened: StatusCode =
    def conditions(read: GenericResponseAs[?, ?]): List[ConditionalResponseAs[?]] = read match
      case read: ResponseAsFromMetadata[?, ?] => read.conditions
      case MappedResponseAs(raw, _, _)        => conditions(raw)
      case _                                  => Nil
    val asked = conditions(sttp.client4.ws.async.asWebSocket[Direct, Unit](_ => ()).delegate)
    List(StatusCode.SwitchingProtocols, StatusCode.Ok)
      .find(status => asked.exists(_.condition(ResponseMetadata(status, "", Nil))))
      .getOrElse(StatusCode.SwitchingProtocols)

  private def notYet(what: String): Nothing =
    throw new UnsupportedOperationException(s"$what is not sent or read by this backend yet")

  private def body(body: GenericRequestBody[?]): HttpBody = body match
    case NoBody                        => HttpBody.Empty
    case StringBody(text, encoding, _) => HttpBody.Bytes(text.getBytes(Charset.forName(encoding)))
    case ByteArrayBody(bytes, _)       => HttpBody.Bytes(bytes)
    case ByteBufferBody(buffer, _)     =>
      val bytes = new Array[Byte](buffer.remaining)
      buffer.duplicate().get(bytes)
      HttpBody.Bytes(bytes)
    case InputStreamBody(stream, _) =>
      try HttpBody.Bytes(stream.readAllBytes())
      finally stream.close()
    case StreamBody(stream)  => HttpBody.Streamed(stream.asInstanceOf[Stream[Chunk[Byte]]])
    case _: FileBody         => notYet("A body that is a file, where it is not the whole of a request or a part of one")
    case _: MultipartBody[?] => notYet("A body of several parts within another")

  /** A part as it is sent: what it carries is at hand or in a file, which is read whole, and is not a stream. */
  private def part(part: Part[? <: BodyPart[?]])(using Async, Io[RegularFiles], StreamApp.IoSupport): MultipartPart =
    val bytes = part.body match
      case FileBody(file, _)    => PlatformFiles.all(file)
      case basic: BasicBodyPart =>
        body(basic) match
          case HttpBody.Bytes(bytes) => bytes
          case HttpBody.Empty        => Array.emptyByteArray
          case _                     => notYet("A part that is not at hand")
      case _ => notYet("A part that is a stream")
    val headers = Seq(gears.async.http.Header("Content-Disposition", part.contentDispositionHeaderValue)) ++
      part.headers
        .filterNot(_.name.equalsIgnoreCase("Content-Disposition"))
        .map(header => gears.async.http.Header(header.name, header.value))
    MultipartPart(headers, bytes)

  /** A web socket of gears' as sttp's: a message is a frame that is the whole of it, and the closing is a frame too,
    * the last there is to receive. What sttp would send in pieces is not sent.
    */
  private final class Socket(socket: WebSocket, val upgradeHeaders: Headers) extends sttp.ws.WebSocket[Direct]:
    private var ended: Option[WebSocketFrame.Close] = None // what the other end closed with, once it was received
    private var closed = false // from this end

    def monad: MonadError[Direct] = DirectMonad

    def receive(): Direct[WebSocketFrame] =
      if ended.nonEmpty then throw WebSocketClosed(ended)
      socket.receive() match
        case null =>
          val (code, reason) = socket.closedWith.getOrElse((1005, ""))
          val close = WebSocketFrame.Close(code, reason)
          ended = Some(close)
          close
        case WebSocketMessage.Text(text)    => WebSocketFrame.Text(text, true, None)
        case WebSocketMessage.Binary(bytes) => WebSocketFrame.Binary(bytes, true, None)

    def send(frame: WebSocketFrame, isContinuation: Boolean = false): Direct[Unit] =
      if isContinuation then notYet("A message in pieces")
      if closed || ended.nonEmpty then throw WebSocketClosed(ended)
      frame match
        case WebSocketFrame.Text(text, last, _) =>
          if !last then notYet("A message in pieces")
          socket.sendText(text)
        case WebSocketFrame.Binary(bytes, last, _) =>
          if !last then notYet("A message in pieces")
          socket.sendBinary(bytes)
        case WebSocketFrame.Close(code, reason) =>
          closed = true
          socket.close(code, reason)
        case WebSocketFrame.Ping(payload) => socket.ping(payload)
        case _: WebSocketFrame.Pong       => () // a ping is answered by the socket itself, as it is read

    def isOpen(): Direct[Boolean] = !closed && ended.isEmpty && socket.closedWith.isEmpty

  /** Runs `socket` through `pipe`: what is received to what is sent. The socket is read by a future of its own, a
    * message ahead of the pipe at most, so that its closing is seen whatever the pipe reads: the pipe is then stopped.
    */
  private def piped(
      socket: WebSocket,
      pipe: Stream[WebSocketFrame.Data[?]] => Stream[WebSocketFrame]
  )(using Async): Unit =
    // Of no buffer, so that the last message has been taken by the pipe when the reading is done.
    val received = SyncChannel[WebSocketFrame.Data[?]]()
    Async.group:
      val reading = Future:
        var open = true
        while open do
          socket.receive() match
            case null                           => open = false
            case WebSocketMessage.Text(text)    => received.send(WebSocketFrame.Text(text, true, None))
            case WebSocketMessage.Binary(bytes) => received.send(WebSocketFrame.Binary(bytes, true, None))
        received.close()
      val sending = Future:
        pipe(Stream.fromChannel(received)).sink {
          case WebSocketFrame.Text(text, _, _)    => socket.sendText(text)
          case WebSocketFrame.Binary(bytes, _, _) => socket.sendBinary(bytes)
          case WebSocketFrame.Close(code, reason) => socket.close(code, reason)
          case WebSocketFrame.Ping(payload)       => socket.ping(payload)
          case _: WebSocketFrame.Pong             => ()
        }.foreachDrop
      Async.either(reading, sending).awaitResult match
        case Left(read)  => read.get
        case Right(sent) => sent.get

  private final class Bodies(using Io[RegularFiles & BlockingOps], StreamApp.IoSupport)
      extends BodyFromResponseAs[Direct, ByteSource, WebSocket, Stream[Chunk[Byte]]](using DirectMonad):
    protected def withReplayableBody(
        response: ByteSource,
        replayableBody: Either[Array[Byte], SttpFile]
    ): Direct[ByteSource] =
      replayableBody match
        case Left(bytes) => Http1.bytes(bytes)
        case Right(file) => Http1.bytes(PlatformFiles.all(file))
    protected def regularIgnore(response: ByteSource): Direct[Unit] =
      while response.readOrNull() != null do ()
    protected def regularAsByteArray(response: ByteSource): Direct[Array[Byte]] = Http1.all(response)
    protected def regularAsFile(response: ByteSource, file: SttpFile): Direct[SttpFile] =
      PlatformFiles.kept(response, file)
    protected def regularAsStream(response: ByteSource): Direct[(Stream[Chunk[Byte]], () => Direct[Unit])] =
      (response.reads, () => ())
    protected def handleWS[T](
        responseAs: GenericWebSocketResponseAs[T, ?],
        meta: ResponseMetadata,
        ws: WebSocket
    ): Direct[T] =
      responseAs match
        case ResponseAsWebSocket(use) =>
          val run = use.asInstanceOf[(sttp.ws.WebSocket[Direct], ResponseMetadata) => Direct[T]]
          run(new Socket(ws, Headers(meta.headers)), meta)
        case ResponseAsWebSocketStream(_, pipe) =>
          piped(ws, pipe.asInstanceOf[Stream[WebSocketFrame.Data[?]] => Stream[WebSocketFrame]]).asInstanceOf[T]
        case _: ResponseAsWebSocketUnsafe[?] =>
          notYet("A web socket handed out to be used after `send` has returned")
    protected def cleanupWhenNotAWebSocket(response: ByteSource, e: NotAWebSocketException): Direct[Unit] = ()
    // A socket that was not asked for as one is closed, as its scope ends.
    protected def cleanupWhenGotWebSocket(response: WebSocket, e: GotAWebSocketException): Direct[Unit] = ()
