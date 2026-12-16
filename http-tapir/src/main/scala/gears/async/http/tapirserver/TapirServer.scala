package gears.async.http.tapirserver

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.BufferedChannel
import gears.async.Future
import gears.async.http.Http1
import gears.async.http.HttpBody
import gears.async.http.HttpException
import gears.async.http.HttpHandler
import gears.async.http.HttpRequest
import gears.async.http.HttpResponse
import gears.async.http.HttpServer
import gears.async.http.Multipart
import gears.async.http.MultipartPart
import gears.async.http.ReceivedBody
import gears.async.http.WebSocket
import gears.async.http.WebSocketMessage
import gears.async.http.direct.Direct
import gears.async.http.direct.DirectMonad
import gears.async.http.direct.GearsStreams
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.RegularFiles
import gears.async.io.Resolving
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Shutdown
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.StreamApp.Signal
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp
import gears.async.tls.Tls
import gears.async.tls.TlsContext

import java.io.ByteArrayInputStream
import java.io.InputStream
import java.nio.ByteBuffer
import java.nio.charset.Charset
import java.nio.charset.StandardCharsets.ISO_8859_1
import java.util.concurrent.CancellationException
import scala.util.Failure
import scala.util.Try

import sttp.capabilities.Streams
import sttp.capabilities.WebSockets
import sttp.model.HasHeaders
import sttp.model.Header
import sttp.model.Method
import sttp.model.Part
import sttp.model.QueryParams
import sttp.model.Uri
import sttp.monad.MonadError
import sttp.tapir.AttributeKey
import sttp.tapir.AttributeMap
import sttp.tapir.CodecFormat
import sttp.tapir.DecodeResult
import sttp.tapir.EndpointInput
import sttp.tapir.FileRange
import sttp.tapir.InputStreamRange
import sttp.tapir.RawBodyType
import sttp.tapir.WebSocketBodyOutput
import sttp.tapir.model.ConnectionInfo
import sttp.tapir.model.ServerRequest
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.CustomiseInterceptors
import sttp.tapir.server.interceptor.Interceptor
import sttp.tapir.server.interceptor.RequestResult
import sttp.tapir.server.interpreter.BodyListener
import sttp.tapir.server.interpreter.RawValue
import sttp.tapir.server.interpreter.RequestBody
import sttp.tapir.server.interpreter.ServerInterpreter
import sttp.tapir.server.interpreter.ToResponseBody
import sttp.ws.WebSocketFrame

/** A server of tapir's endpoints, said a thing at a time and then started: where it listens, what it serves, and how.
  * {{{
  * val hello = endpoint.get.in("hello").out(stringBody).serverLogicSuccess[Direct](_ => "hello")
  * TapirServer().port(8080).addEndpoint(hello).startAndWait()
  * }}}
  * It listens on this machine's own address (127.0.0.1) and on port 8080, unless told. Each of these gives a server
  * that is as this one but for what was said, and none of them starts anything.
  */
final case class TapirServer private (
    host: IpAddress,
    port: Int,
    endpoints: Vector[ServerEndpoint[GearsStreams & WebSockets, Direct]],
    interceptors: List[Interceptor[Direct]],
    tls: TlsContext | Null,
    settings: HttpServer.Settings
):

  /** The address it listens on: `IpAddress.IPv4Any` for every address the machine has. */
  def host(address: IpAddress): TapirServer = copy(host = address)

  /** The port it listens on: 0 for one that the system picks, which the server says once started (`Binding.port`). */
  def port(port: Int): TapirServer = copy(port = port)

  def addEndpoint(endpoint: ServerEndpoint[GearsStreams & WebSockets, Direct]): TapirServer =
    copy(endpoints = endpoints :+ endpoint)

  def addEndpoints(more: Iterable[ServerEndpoint[GearsStreams & WebSockets, Direct]]): TapirServer =
    copy(endpoints = endpoints ++ more)

  /** What every request and response goes through, in place of tapir's own (`TapirServer.interceptors`). */
  def interceptors(interceptors: List[Interceptor[Direct]]): TapirServer = copy(interceptors = interceptors)

  /** Its connections are secured, as `context` says, which is who the server is. It serves HTTP/2 to the clients that
    * ask for it where the context names it, as a browser needs it to: `context.protocols("h2", "http/1.1")`.
    */
  def secured(context: TlsContext): TapirServer = copy(tls = context)

  /** How long it waits on a client, and how much it takes from one (`HttpServer.Settings`). */
  def settings(settings: HttpServer.Settings): TapirServer = copy(settings = settings)

  /** Starts it: it listens, and serves for as long as the scope, or until it is stopped (`Binding.stop`), and then
    * listens no more. What it could not listen on fails here.
    */
  def start()(using
      io: Io[IpStreams & Resolving & RegularFiles],
      support: StreamApp.IoSupport
  )(using Scope, Async.Spawn): TapirServer.Binding =
    val shutdown = Shutdown()
    val handler = TapirServer.handler(endpoints.toList, interceptors)
    // What it listens with is its own, and is closed when it stops serving, however it does: so it is made where it
    // serves, which says here where it listens, or that it could not.
    val bound = Future.Promise[IpSocketAddress]()
    val serving = Scope.bracket {
      Future {
        Scope {
          val opened = Try {
            val listener = tcp.bind(IpSocketAddress(host, port))
            val secure = tls match
              case null                => null
              case context: TlsContext => Tls.server(context)
            (listener, secure)
          }
          bound.complete(opened.map(_(0).address.asInstanceOf[IpSocketAddress]))
          for (listener, secure) <- opened do HttpServer.serve(listener, handler, secure, settings, shutdown)
        }
      }
    } { serving =>
      // With its scope it is stopped at once, and has stopped when the scope has ended.
      serving.cancel()
      serving.awaitResult: Unit
    }
    new TapirServer.Binding(bound.asFuture.awaitResult.get, shutdown, serving)

  /** Starts it, and serves until the program is told to end (`Interrupt`, which Ctrl-C sends, or `Terminate`), when it
    * stops in good order (`Binding.stop`) and returns. Where the program's support has no signals, it serves until what
    * called it is cancelled. `started` is told where it listens, once it does.
    */
  def startAndWait(started: TapirServer.Binding => Unit = _ => ())(using
      io: Io[IpStreams & Resolving & RegularFiles],
      support: StreamApp.IoSupport
  )(using Async.Spawn): Unit = Scope:
    val binding = start()
    started(binding)
    val signals =
      try Some(support.signals(Signal.Interrupt, Signal.Terminate))
      catch case _: UnsupportedOperationException => None
    signals match
      case Some(signals) =>
        signals.take(1).runToList: Unit
        binding.stop()
      case None => binding.join()

/** Tapir's endpoints as what an `HttpServer` serves: their logic is of the effect `Direct`, and a body that is streamed
  * is one of gears' streams (`GearsStreams`).
  * {{{
  * val hello = endpoint.get.in("hello").out(stringBody).serverLogicSuccess[Direct](_ => "hello")
  * Scope(HttpServer.serve(tcp.bind(address), TapirServer.handler(List(hello))))
  * }}}
  * It makes requests and responses of tapir's out of those of `gears.async.http`, and nothing else. A body of several
  * parts (`multipartBody`) is taken and made whole, in memory, up to what the endpoint allows (`maxLength`).
  *
  * A body that is a file (`fileBody`) is what a file is to tapir on the platform. On the JVM and Scala Native it is one
  * of the system's: a file that is received is one of the program's own (`StreamApp.IoSupport.temporaryFile`), written
  * as the body is read and removed when the request has been answered, and a file that is sent is read as it is
  * written, whole or the part of it that is asked for. On Scala.js it is one of JavaScript's, which is in memory.
  *
  * A web socket is an endpoint whose output is `webSocketBody` of `GearsStreams`: a function of the stream of what is
  * received to the stream of what is sent, over HTTP/1.1 or as a stream of a connection that speaks HTTP/2. The socket
  * is read whether or not the function reads what it is given, so pings are answered and its closing is seen, and it is
  * pinged as the endpoint says (`autoPing`). When the other end closes it, the function's stream is stopped; a message
  * that the endpoint cannot read closes it (1007). Messages come whole, and pings and pongs are the socket's own
  * business: an endpoint that asks to be given them (`autoPongOnPing(false)`, `ignorePong(false)`) is one this server
  * fails.
  *
  * What tapir has no word for is asked of the request, by inputs of this server's own: `connection`, `requestTrailers`
  * and `responseTrailers`. Tapir's own `connectionInfo` says whether the connection is secured and no more, its
  * addresses being of a type that not every platform has.
  */
object TapirServer:

  /** A server of no endpoints yet, on this machine's own address and port 8080, with tapir's own interceptors. */
  def apply(): TapirServer =
    new TapirServer(IpAddress.IPv4Loopback, 8080, Vector.empty, interceptors, null, HttpServer.Settings())

  /** A server that has started: where it listens, and the stopping of it. */
  final class Binding private[tapirserver] (
      val address: IpSocketAddress,
      shutdown: Shutdown,
      serving: Future[Unit]
  ):
    /** The port it listens on, which is the system's pick where none was said. */
    def port: Int = address.port

    /** Stops it in good order: no more connections are taken, requests being answered are answered, within the time its
      * settings give them (`grace`), and this returns when it has stopped.
      */
    def stop()(using Async): Unit =
      shutdown.request()
      join()

    /** Returns when it has stopped serving, however it was stopped, and fails as it did if it failed. */
    def join()(using Async): Unit = serving.awaitResult match
      case Failure(_: CancellationException) => () // stopped with its scope
      case ended                             => ended.get

  /** The headers that trailed a request's body: asked once the body has been read, and none before that. */
  final class RequestTrailers private[tapirserver] (body: ReceivedBody):
    def apply(): Seq[gears.async.http.Header] = body.trailers

  /** The headers that are to trail a response's body, which the logic of an endpoint says: what it gives is not worked
    * out then, but when the body has been written, so that it may be of what the body turned out to be. A response of
    * an endpoint that takes this is sent as one that may have them, which over HTTP/1.1 is in chunks.
    */
  final class ResponseTrailers private[tapirserver] ():
    @volatile private var headers: () => Seq[gears.async.http.Header] = () => Nil
    def set(trailers: => Seq[gears.async.http.Header]): Unit = headers = () => trailers
    def apply(): Seq[gears.async.http.Header] = headers()

  private val Connected = new AttributeKey[gears.async.http.ConnectionInfo]("gears.async.http.ConnectionInfo")
  private val Received = new AttributeKey[RequestTrailers]("gears.async.http.tapirserver.RequestTrailers")
  private val Trailing = new AttributeKey[Trailed]("gears.async.http.tapirserver.ResponseTrailers")

  /** The response's trailers, and whether an endpoint took them. */
  private final class Trailed:
    val trailers = new ResponseTrailers
    @volatile var taken = false

  private def asked[T](what: String, request: ServerRequest, key: AttributeKey[T]): T =
    request
      .attribute(key)
      .getOrElse(throw new IllegalStateException(s"$what is of a request that `TapirServer` serves"))

  /** What is known of the connection a request came over: its addresses, and how it is secured, with the certificate
    * its client gave, if it gave one.
    * {{{
    * endpoint.get.in("whoami").in(TapirServer.connection).out(stringBody)
    *   .serverLogicSuccess[Direct](connection => connection.peerAddress.toString)
    * }}}
    */
  val connection: EndpointInput[gears.async.http.ConnectionInfo] =
    sttp.tapir.extractFromRequest(asked("The connection", _, Connected))

  /** The headers that trail the request's body, to be asked for once the body has been read. */
  val requestTrailers: EndpointInput[RequestTrailers] =
    sttp.tapir.extractFromRequest(asked("What trails a request", _, Received))

  /** Where the logic of an endpoint says what is to trail the response's body. */
  val responseTrailers: EndpointInput[ResponseTrailers] =
    sttp.tapir.extractFromRequest { request =>
      val trailed = asked("What trails a response", request, Trailing)
      trailed.taken = true
      trailed.trailers
    }

  /** The interceptors tapir gives a server that asks for nothing else: its answers to what no endpoint takes, and to
    * what fails.
    */
  def interceptors: List[Interceptor[Direct]] = new CustomiseInterceptors[Direct, Any](_ => ()).interceptors

  /** A handler that answers each request with what `endpoints` make of it, and one that none of them takes with 404.
    */
  def handler(
      endpoints: List[ServerEndpoint[GearsStreams & WebSockets, Direct]],
      interceptors: List[Interceptor[Direct]] = interceptors
  )(using AsyncOperations, Io[RegularFiles], StreamApp.IoSupport): HttpHandler =
    given MonadError[Direct] = DirectMonad
    given BodyListener[Direct, HttpBody] = Listener
    val requests = new RequestBodies
    HttpHandler: incoming =>
      val request = incoming.request
      // What makes the bodies of responses is this request's own: a file it sends is open until it has been answered.
      val responses = new ResponseBodies(incoming.scope, summon[Async])
      val interpreter = new ServerInterpreter[GearsStreams & WebSockets, Direct, HttpBody, GearsStreams](
        _ => endpoints,
        requests,
        responses,
        interceptors,
        _ => () // a file that was received is removed with the scope it was received in
      )
      val trailed = new Trailed
      val attributes = AttributeMap.Empty
        .put(Connected, incoming.connection)
        .put(Received, new RequestTrailers(request.body))
        .put(Trailing, trailed)
      interpreter(Request(request, uri(request), attributes, incoming.connection.version, incoming.scope)) match
        case RequestResult.Response(response, _) =>
          val body = response.body.getOrElse(HttpBody.Empty)
          // A body of several parts says in its head what is between them, which only the body knows.
          val between = responses.between
          val headers = response.headers.map { header =>
            val several = header.name.equalsIgnoreCase("Content-Type") && between.nonEmpty &&
              header.value.trim.toLowerCase.startsWith("multipart/") && Multipart.boundary(header.value).isEmpty
            gears.async.http
              .Header(header.name, if several then s"${header.value}; boundary=${between.get}" else header.value)
          }
          socket(body, Nil) match
            case Some((socket, after)) =>
              // The endpoint's answer is a web socket: whether the request asked for one is the socket's to say.
              val agreed = WebSocket.accept(request) { opened =>
                val served = Try(socket.serve(opened))
                after.foreach(_(served.map(_ => ())))
                served.get
              }
              if agreed.status != 101 then agreed
              else
                agreed.copy(headers = agreed.headers ++ headers.filterNot(header => Framing(header.name.toLowerCase)))
            case None =>
              HttpResponse(
                response.code.code,
                headers,
                if trailed.taken then HttpBody.Trailed(body, () => trailed.trailers()) else body
              )
        case RequestResult.Failure(_) => HttpResponse(404)

  /** The headers of an endpoint's answer that say how a body is sent, which a web socket has none of. */
  private val Framing = Set("content-type", "content-length", "transfer-encoding")

  /** The web socket `body` is, if it is one, and what is to be told when it is done with. */
  private def socket(
      body: HttpBody,
      after: List[Try[Unit] => Async ?=> Unit]
  ): Option[(Socket, List[Try[Unit] => Async ?=> Unit])] =
    body match
      case HttpBody.Upgrade(socket: Socket) => Some((socket, after))
      case HttpBody.Listened(inner, told)   => socket(inner, told :: after)
      case _                                => None

  /** An endpoint's web socket, as the body of its answer: it is the handler that agrees to it, which knows the request,
    * and this is what it is then to do.
    */
  private final class Socket(val serve: WebSocket => Async ?=> Unit) extends ((Connection, Async) => Unit):
    def apply(connection: Connection, async: Async): Unit =
      throw new IllegalStateException("A web socket of an endpoint is agreed to by `TapirServer`'s handler")

  /** Serves `opened` with `pipe`: what is received, as `o` reads it, to what is sent, as `o` writes it. The socket is
    * read by a future of its own, a message ahead of the pipe at most, and pinged by another.
    */
  private def piped[REQ, RESP](
      pipe: Stream[REQ] => Stream[RESP],
      o: WebSocketBodyOutput[?, REQ, RESP, ?, GearsStreams],
      opened: WebSocket
  )(using Async, AsyncOperations): Unit =
    val received = BufferedChannel[REQ | Stream.End.type](1)
    def read(frame: WebSocketFrame): REQ =
      o.requests.decode(frame) match
        case DecodeResult.Value(value)     => value
        case failure: DecodeResult.Failure =>
          // Not what the endpoint takes: the socket is closed for it, as one sent what cannot be read (1007).
          opened.close(1007, "Not a message that is read here")
          throw new HttpException(s"A message of a web socket was not read: $failure")
    Async.group:
      val reading = Future:
        var open = true
        while open do
          opened.receive() match
            case null =>
              open = false
              // An endpoint that reads the closing too is given it, as the last of what is received.
              if o.decodeCloseRequests then
                val (code, reason) = opened.closedWith.getOrElse((1005, ""))
                received.send(read(WebSocketFrame.Close(code, reason)))
            case WebSocketMessage.Text(text)    => received.send(read(WebSocketFrame.Text(text, true, None)))
            case WebSocketMessage.Binary(bytes) => received.send(read(WebSocketFrame.Binary(bytes, true, None)))
        received.send(Stream.End)
      val sending = Future:
        pipe(Stream.fromChannel[REQ](received)).evalSink { sent =>
          o.responses.encode(sent) match
            case WebSocketFrame.Text(text, _, _)    => opened.sendText(text)
            case WebSocketFrame.Binary(bytes, _, _) => opened.sendBinary(bytes)
            case WebSocketFrame.Close(code, reason) => opened.close(code, reason)
            case WebSocketFrame.Ping(payload)       => opened.ping(payload)
            case _: WebSocketFrame.Pong             => ()
        }.foreachDrop
      o.autoPing.foreach: (every, ping) =>
        Future:
          while true do
            AsyncOperations.sleep(every.toMillis)
            opened.ping(ping.payload)
      // Whichever is done first: the pipe, having sent all it had to, or the reading, the other end having closed the
      // socket. The rest is stopped as the group is left.
      Async.either(reading, sending).awaitResult match
        case Left(read)  => read.get
        case Right(sent) => sent.get

  /** Where `request` was sent, as its scheme, its authority and its target say. */
  private def uri(request: HttpRequest[ByteSource]): Uri =
    val target = request.target
    val text =
      if target.startsWith("/") then
        s"${request.scheme}://${if request.authority.isEmpty then "localhost" else request.authority}$target"
      else if target == "*" then s"${request.scheme}://localhost/"
      else target
    Uri.parse(text).getOrElse(throw new HttpException(s"Not what a request can ask for: `${target.take(80)}`"))

  private final case class Request(
      request: HttpRequest[ByteSource],
      uri: Uri,
      attributes: AttributeMap,
      protocol: String,
      scope: Scope
  ) extends ServerRequest:
    def connectionInfo: ConnectionInfo = ConnectionInfo(None, None, Some(request.scheme == "https"))
    def underlying: Any = request
    def pathSegments: List[String] = uri.pathSegments.segments.map(_.v).filter(_.nonEmpty).toList
    def queryParameters: QueryParams = uri.params
    // A web socket is asked for with CONNECT over HTTP/2, and is an endpoint of GET whichever way it was asked for.
    def method: Method = Method(if WebSocket.asked(request) then "GET" else request.method)
    // The host is the request's authority, and tapir is told it as the header it came as.
    val headers: Seq[Header] =
      (if request.authority.isEmpty then Nil else Seq(Header("Host", request.authority))) ++
        request.headers.map(header => Header(header.name, header.value))
    def attribute[T](k: AttributeKey[T]): Option[T] = attributes.get(k)
    def attribute[T](k: AttributeKey[T], v: T): ServerRequest = copy(attributes = attributes.put(k, v))
    def withUnderlying(underlying: Any): ServerRequest =
      copy(request = underlying.asInstanceOf[HttpRequest[ByteSource]])

  private def notYet(what: String): Nothing =
    throw new UnsupportedOperationException(s"$what is not taken or made by this server yet")

  private final class RequestBodies(using Io[RegularFiles], StreamApp.IoSupport)
      extends RequestBody[Direct, GearsStreams]:
    val streams: Streams[GearsStreams] = GearsStreams

    private def body(request: ServerRequest) = request.underlying.asInstanceOf[HttpRequest[ByteSource]].body

    // The scope the request is answered in: a file that is made of it lasts that long.
    private def scope(request: ServerRequest) = request.asInstanceOf[Request].scope

    def toRaw[R](request: ServerRequest, bodyType: RawBodyType[R], maxBytes: Option[Long]): Direct[RawValue[R]] =
      def bytes = Http1.all(body(request), maxBytes.getOrElse(Long.MaxValue))
      bodyType match
        case RawBodyType.StringBody(charset)  => RawValue(new String(bytes, charset))
        case RawBodyType.ByteArrayBody        => RawValue(bytes)
        case RawBodyType.ByteBufferBody       => RawValue(ByteBuffer.wrap(bytes))
        case RawBodyType.InputStreamBody      => RawValue(new ByteArrayInputStream(bytes))
        case RawBodyType.InputStreamRangeBody =>
          val read = bytes
          RawValue(InputStreamRange(() => new ByteArrayInputStream(read)))
        case RawBodyType.FileBody =>
          val file = PlatformFiles.received(body(request), maxBytes.getOrElse(Long.MaxValue))(using scope(request))
          RawValue(FileRange(file))
        case several: RawBodyType.MultipartBody =>
          given Scope = scope(request)
          val boundary = request
            .header("Content-Type")
            .flatMap(Multipart.boundary)
            .getOrElse(throw new HttpException("A body of several parts that does not say what is between them", 400))
          val parts = Multipart.parse(bytes, boundary).flatMap { read =>
            for
              name <- read.name
              kind <- several.partType(name)
            yield Part(
              name,
              part(kind, read.body),
              read.disposition - "name",
              read.headers
                .filterNot(_.name.equalsIgnoreCase("Content-Disposition"))
                .map(header => Header(header.name, header.value))
            )
          }
          RawValue(parts)

    // What a part is to an endpoint, by the kind of body its codec reads.
    private def part(kind: RawBodyType[?], bytes: Array[Byte])(using Scope, Async): Any = kind match
      case RawBodyType.StringBody(charset)  => new String(bytes, charset)
      case RawBodyType.ByteArrayBody        => bytes
      case RawBodyType.ByteBufferBody       => ByteBuffer.wrap(bytes)
      case RawBodyType.InputStreamBody      => new ByteArrayInputStream(bytes)
      case RawBodyType.InputStreamRangeBody => InputStreamRange(() => new ByteArrayInputStream(bytes))
      case RawBodyType.FileBody             => FileRange(PlatformFiles.received(Http1.bytes(bytes), Long.MaxValue))
      case _: RawBodyType.MultipartBody     => notYet("A part that is of several parts itself")

    def toStream(request: ServerRequest, maxBytes: Option[Long]): streams.BinaryStream =
      val source = body(request)
      val stream: Stream[Chunk[Byte]] = maxBytes match
        case None       => source.reads
        case Some(most) =>
          var read = 0L
          Stream.untilNull:
            val bytes = source.readOrNull()
            if bytes != null then
              read += bytes.size
              if read > most then throw new HttpException(s"A body of more than $most bytes", 413)
            bytes
      stream.asInstanceOf[streams.BinaryStream]

  private final class ResponseBodies(scope: Scope, async: Async)(using
      AsyncOperations,
      Io[RegularFiles],
      StreamApp.IoSupport
  ) extends ToResponseBody[HttpBody, GearsStreams]:
    // `scope` and `async` are the request's, for the files a response is made of, which are read as it is made: they
    // are not given to all that is here, most of which runs later and elsewhere, as a web socket does.
    val streams: Streams[GearsStreams] = GearsStreams

    /** What is between the parts of the body made, if it is of several: which the head is to say. */
    var between: Option[String] = None

    private def all(stream: InputStream): Array[Byte] =
      try stream.readAllBytes()
      finally stream.close()

    def fromRawValue[R](v: R, headers: HasHeaders, format: CodecFormat, bodyType: RawBodyType[R]): HttpBody =
      bodyType match
        case RawBodyType.StringBody(charset) => HttpBody.Bytes(v.getBytes(charset))
        case RawBodyType.ByteArrayBody       => HttpBody.Bytes(v)
        case RawBodyType.ByteBufferBody      =>
          val bytes = new Array[Byte](v.remaining)
          v.duplicate().get(bytes)
          HttpBody.Bytes(bytes)
        case RawBodyType.InputStreamBody        => HttpBody.Bytes(all(v))
        case RawBodyType.InputStreamRangeBody   => HttpBody.Bytes(all(v.inputStreamFromRangeStart()))
        case RawBodyType.FileBody               => PlatformFiles.sent(v)(using scope, async)
        case several: RawBodyType.MultipartBody =>
          val parts = v.flatMap { part =>
            several.partType(part.name).map { kind =>
              val headers = Seq(gears.async.http.Header("Content-Disposition", part.contentDispositionHeaderValue)) ++
                part.headers
                  .filterNot(_.name.equalsIgnoreCase("Content-Disposition"))
                  .map(header => gears.async.http.Header(header.name, header.value))
              MultipartPart(headers, bytes(kind, part.body))
            }
          }
          val boundary = Multipart.boundaryFor(parts)
          between = Some(boundary)
          HttpBody.Bytes(Multipart.bytes(parts, boundary))

    // The bytes of a part, by the kind of body its codec made.
    private def bytes(kind: RawBodyType[?], value: Any): Array[Byte] = (kind, value) match
      case (RawBodyType.StringBody(charset), text: String)  => text.getBytes(charset)
      case (RawBodyType.ByteArrayBody, bytes: Array[Byte])  => bytes
      case (RawBodyType.ByteBufferBody, buffer: ByteBuffer) =>
        val bytes = new Array[Byte](buffer.remaining)
        buffer.duplicate().get(bytes)
        bytes
      case (RawBodyType.InputStreamBody, stream: InputStream)          => all(stream)
      case (RawBodyType.InputStreamRangeBody, range: InputStreamRange) => all(range.inputStreamFromRangeStart())
      case (RawBodyType.FileBody, range: FileRange)                    => PlatformFiles.all(range.file)(using async)
      case _ => notYet("A part that is of several parts itself")

    def fromStreamValue(
        v: streams.BinaryStream,
        headers: HasHeaders,
        format: CodecFormat,
        charset: Option[Charset]
    ): HttpBody =
      HttpBody.Streamed(v.asInstanceOf[Stream[Chunk[Byte]]], headers.contentLength)

    def fromWebSocketPipe[REQ, RESP](
        pipe: streams.Pipe[REQ, RESP],
        o: WebSocketBodyOutput[streams.Pipe[REQ, RESP], REQ, RESP, ?, GearsStreams]
    ): HttpBody =
      // Pings are answered and pongs passed over by the socket itself, which gives neither to who reads it.
      if !o.autoPongOnPing then notYet("A web socket whose pings are the endpoint's to answer")
      if !o.ignorePong then notYet("A web socket whose pongs are given to the endpoint")
      HttpBody.Upgrade(new Socket(opened => piped(pipe.asInstanceOf[Stream[REQ] => Stream[RESP]], o, opened)))

  private object Listener extends BodyListener[Direct, HttpBody]:
    def onComplete(body: HttpBody)(cb: Try[Unit] => Direct[Unit]): Direct[HttpBody] =
      HttpBody.Listened(body, result => cb(result))
