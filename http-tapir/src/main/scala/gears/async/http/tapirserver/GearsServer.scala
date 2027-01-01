package gears.async.http.tapirserver

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.CancelSignal
import gears.async.CancelSource
import gears.async.Future
import gears.async.SyncChannel
import gears.async.http.ContentEncoding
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
import gears.async.http.WebSocketControl
import gears.async.http.WebSocketException
import gears.async.http.WebSocketMessage
import gears.async.http.direct.BlockingOps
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
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp
import gears.async.tls.Tls
import gears.async.tls.TlsContext

import java.io.ByteArrayInputStream
import java.io.IOException
import java.io.InputStream
import java.nio.ByteBuffer
import java.nio.charset.Charset
import java.nio.charset.StandardCharsets.ISO_8859_1
import java.util.concurrent.CancellationException
import scala.util.Failure
import scala.util.Success
import scala.util.Try

import sttp.capabilities.StreamMaxLengthExceededException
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
import sttp.tapir.server.interceptor.log.DefaultServerLog
import sttp.tapir.server.interpreter.BodyListener
import sttp.tapir.server.interpreter.PrepareServerEndpoints
import sttp.tapir.server.interpreter.RawValue
import sttp.tapir.server.interpreter.RequestBody
import sttp.tapir.server.interpreter.ServerInterpreter
import sttp.tapir.server.interpreter.ToResponseBody
import sttp.tapir.server.model.IncompleteRequestBodyException
import sttp.ws.WebSocketFrame

/** A server of tapir's endpoints, said a thing at a time and then started: where it listens, what it serves, and how.
  * {{{
  * val hello = endpoint.get.in("hello").out(stringBody).serverLogicSuccess[Direct](_ => "hello")
  * GearsServer().port(8080).addEndpoint(hello).startAndWait()
  * }}}
  * It listens on this machine's own address (127.0.0.1) and on port 8080, unless told. Each of these gives a server
  * that is as this one but for what was said, and none of them starts anything.
  */
final case class GearsServer private (
    host: IpAddress,
    port: Int,
    endpoints: Vector[ServerEndpoint[GearsStreams & WebSockets, Direct]],
    interceptors: List[Interceptor[Direct]],
    tls: TlsContext | Null,
    settings: HttpServer.Settings,
    compression: Option[Int] = None
):

  /** The address it listens on: `IpAddress.IPv4Any` for every address the machine has. */
  def host(address: IpAddress): GearsServer = copy(host = address)

  /** The port it listens on: 0 for one that the system picks, which the server says once started (`Binding.port`). */
  def port(port: Int): GearsServer = copy(port = port)

  def addEndpoint(endpoint: ServerEndpoint[GearsStreams & WebSockets, Direct]): GearsServer =
    copy(endpoints = endpoints :+ endpoint)

  def addEndpoints(more: Iterable[ServerEndpoint[GearsStreams & WebSockets, Direct]]): GearsServer =
    copy(endpoints = endpoints ++ more)

  /** What every request and response goes through, in place of tapir's own (`GearsServer.interceptors`). */
  def interceptors(interceptors: List[Interceptor[Direct]]): GearsServer = copy(interceptors = interceptors)

  /** Its connections are secured, as `context` says, which is who the server is. It serves HTTP/2 to the clients that
    * ask for it where the context names it, as a browser needs it to: `context.protocols("h2", "http/1.1")`.
    */
  def secured(context: TlsContext): GearsServer = copy(tls = context)

  /** How long it waits on a client, and how much it takes from one (`HttpServer.Settings`). */
  def settings(settings: HttpServer.Settings): GearsServer = copy(settings = settings)

  /** Compresses responses of at least `minimum` bytes for clients that accept it, decompresses request bodies
    * (`ContentEncoding.handler`), and compresses web socket messages for clients that offer to (`permessage-deflate`).
    * Off unless asked for.
    */
  def compressed(minimum: Int = 1024): GearsServer = copy(compression = Some(minimum))

  /** Starts it: it listens, and serves for as long as the scope, or until it is stopped (`Binding.stop`), and then
    * listens no more. What it could not listen on fails here.
    */
  def start()(using
      io: Io[IpStreams & Resolving & RegularFiles & BlockingOps],
      support: StreamApp.IoSupport
  )(using Scope, Async.Spawn): GearsServer.Binding =
    val shutdown = CancelSource()
    val plain =
      GearsServer.handler(endpoints.toList, interceptors, shutdown.signal, compressSockets = compression.isDefined)
    val handler = compression.fold(plain)(minimum => ContentEncoding.handler(plain, minimum))
    // What it listens with is its own, and is closed when it stops serving, however it does: so it is made where it
    // serves, which says here where it listens, or that it could not.
    val bound = Future.Promise[IpSocketAddress]()
    val running =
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
          for (listener, secure) <- opened do HttpServer.serve(listener, handler, secure, settings, shutdown.signal)
        }
      }
    val serving = Scope.bracket(running) { serving =>
      // With its scope it is stopped at once, and has stopped when the scope has ended.
      serving.cancel()
      serving.awaitResult: Unit
    }
    new GearsServer.Binding(bound.asFuture.awaitResult.get, shutdown, serving)

  /** Starts it, and serves until what called it is cancelled, as a program that is told to end is: it does not return
    * otherwise, unless the server fails. `started` is told where it listens, once it does.
    */
  def startAndWait(started: GearsServer.Binding => Unit = _ => ())(using
      io: Io[IpStreams & Resolving & RegularFiles & BlockingOps],
      support: StreamApp.IoSupport
  )(using Async.Spawn): Unit = Scope:
    val binding = start()
    started(binding)
    binding.join()

/** Tapir's endpoints as what an `HttpServer` serves: their logic is of the effect `Direct`, and a body that is streamed
  * is one of gears' streams (`GearsStreams`).
  * {{{
  * val hello = endpoint.get.in("hello").out(stringBody).serverLogicSuccess[Direct](_ => "hello")
  * Scope(HttpServer.serve(tcp.bind(address), GearsServer.handler(List(hello))))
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
  * pinged as the endpoint says (`autoPing`). When the other end closes it, the function answers what it was sent before
  * that, and its stream is then stopped; a message that the endpoint cannot read closes it (1007). Messages come whole,
  * whether or not the endpoint asks for their pieces to be joined. Pings are answered and pongs passed over, unless the
  * endpoint asks to be given them (`autoPongOnPing(false)`, `ignorePong(false)`). When the server is asked to stop, a
  * socket is closed as one that is going away (1001) and served until the other end has closed it too.
  *
  * What tapir has no word for is asked of the request, by inputs of this server's own: `connection`, `requestTrailers`
  * and `responseTrailers`. Tapir's own `connectionInfo` says whether the connection is secured and no more, its
  * addresses being of a type that not every platform has.
  */
object GearsServer:

  /** A server of no endpoints yet, on this machine's own address and port 8080, with tapir's own interceptors. */
  def apply(): GearsServer =
    new GearsServer(IpAddress.IPv4Loopback, 8080, Vector.empty, interceptors, null, HttpServer.Settings())

  /** A server that has started: where it listens, and the stopping of it. */
  final class Binding private[tapirserver] (
      val address: IpSocketAddress,
      shutdown: CancelSource,
      serving: Future[Unit]
  ):
    /** The port it listens on, which is the system's pick where none was said. */
    def port: Int = address.port

    /** Stops it in good order: no more connections are taken, requests being answered are answered, within the time its
      * settings give them (`grace`), and this returns when it has stopped.
      */
    def stop()(using Async): Unit =
      shutdown.cancel()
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
      .getOrElse(throw new IllegalStateException(s"$what is of a request that `GearsServer` serves"))

  /** What is known of the connection a request came over: its addresses, and how it is secured, with the certificate
    * its client gave, if it gave one.
    * {{{
    * endpoint.get.in("whoami").in(GearsServer.connection).out(stringBody)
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

  /** An endpoint with its logic, as this server serves one: `List[GearsServer.Endpoint]`. */
  type Endpoint = ServerEndpoint[GearsStreams & WebSockets, Direct]

  /** Tapir's interceptors, to be changed before they are a server's:
    * {{{
    * GearsServer().interceptors(GearsServer.customise.serverLog(GearsServer.log(println)).interceptors)
    * }}}
    */
  def customise: CustomiseInterceptors[Direct, Any] = new CustomiseInterceptors[Direct, Any](_ => ())

  /** Tapir's log of each request and how it was answered, said to `handled`; and of what failed with an exception, said
    * to `failed`, which says nothing unless told.
    */
  def log(
      handled: String => Async ?=> Unit,
      failed: (String, Throwable) => Async ?=> Unit = (_, _) => ()
  ): DefaultServerLog[Direct] =
    DefaultServerLog[Direct](
      doLogWhenReceived = _ => (),
      doLogWhenHandled = (said, _) => handled(said),
      doLogAllDecodeFailures = (_, _) => (),
      doLogExceptions = (said, failure) => failed(said, failure),
      noLog = ()
    )

  /** The interceptors tapir gives a server that asks for nothing else: its answers to what no endpoint takes, and to
    * what fails.
    */
  def interceptors: List[Interceptor[Direct]] = new CustomiseInterceptors[Direct, Any](_ => ()).interceptors

  /** A handler that answers each request with what `endpoints` make of it, and one that none of them takes with 404.
    * Endpoints that cannot be served, as one that reads a request's body twice, fail here. `shutdown` is the request to
    * stop of the server it is given to, if that has one: a web socket that is open then is closed for it (1001). With
    * `compressSockets`, web socket messages are compressed for clients that offer to.
    */
  def handler(
      endpoints: List[ServerEndpoint[GearsStreams & WebSockets, Direct]],
      interceptors: List[Interceptor[Direct]] = interceptors,
      shutdown: CancelSignal = CancelSignal.never,
      compressSockets: Boolean = false
  )(using AsyncOperations, Io[RegularFiles & BlockingOps], StreamApp.IoSupport): HttpHandler =
    // What tapir says blocks, as its own reading of files does, is run as the backend runs what blocks.
    given MonadError[Direct] = DirectMonad.onBackend
    given BodyListener[Direct, HttpBody] = Listener
    val requests = new RequestBodies
    val prepared = PrepareServerEndpoints(endpoints)
    HttpHandler: incoming =>
      val request = incoming.request
      // What makes the bodies of responses is this request's own: a file it sends is open until it has been answered.
      val responses = new ResponseBodies(incoming.scope, summon[Async], shutdown)
      val interpreter = new ServerInterpreter[GearsStreams & WebSockets, Direct, HttpBody, GearsStreams](
        prepared,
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
      val asked =
        Request(request, uri(request), attributes, incoming.connection.version, incoming.scope, incoming.length)
      interpreter(asked) match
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
              // What listens for the answer is told as the socket opens: that is the answer, and it has no end to wait
              // for that is the request's.
              val agreed = WebSocket.accept(request, compress = compressSockets) { opened =>
                after.foreach(_(scala.util.Success(())))
                socket.serve(opened)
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
      throw new IllegalStateException("A web socket of an endpoint is agreed to by `GearsServer`'s handler")

  /** Serves `opened` with `pipe`: what is received, as `o` reads it, to what is sent, as `o` writes it. The socket is
    * read by a future of its own, a message ahead of the pipe at most, and pinged by another. Pings are given to the
    * pipe where the endpoint answers them itself, and pongs where it does not pass them over. When `shutdown` is asked
    * for the socket is closed as one that is going away (1001), nothing more is sent, and it is served until the other
    * end has closed it too.
    *
    * When the other end closes the socket, the pipe first answers what came before that: the closing is answered once
    * the pipe has read all there was, which one that takes a message at a time does when it has sent its answer to the
    * last, or has ended. One that does neither is given as long as a write is (`writeTimeout`), and is then stopped.
    */
  private def piped[REQ, RESP](
      pipe: Stream[REQ] => Stream[RESP],
      o: WebSocketBodyOutput[?, REQ, RESP, ?, GearsStreams],
      opened: WebSocket,
      shutdown: CancelSignal
  )(using Async, AsyncOperations): Unit =
    // Of no buffer, so that the last message has been taken by the pipe when the reading is done.
    val received = SyncChannel[REQ]()
    // Done when the pipe asks for more than there was.
    val readAll = Future.Promise[Unit]()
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
        var took = false // whether the pipe has taken anything, and so may have something to answer
        def give(message: REQ): Unit =
          received.send(message)
          took = true
        while open do
          opened.receiveAny(answerPings = o.autoPongOnPing, answerClose = false) match
            case null                           => open = false
            case WebSocketMessage.Text(text)    => give(read(WebSocketFrame.Text(text, true, None)))
            case WebSocketMessage.Binary(bytes) => give(read(WebSocketFrame.Binary(bytes, true, None)))
            case WebSocketControl.Ping(payload) =>
              if !o.autoPongOnPing then give(read(WebSocketFrame.Ping(payload)))
            case WebSocketControl.Pong(payload) =>
              if !o.ignorePong then give(read(WebSocketFrame.Pong(payload)))
        took
      val sending = Future:
        pipe(Stream.fromChannel(received) ++ Stream.evalSink(readAll.complete(Success(())))).sink { sent =>
          // What is to be sent after the socket was closed for a server that is stopping is dropped.
          if !shutdown.isCancelled then
            try
              o.responses.encode(sent) match
                case WebSocketFrame.Text(text, _, _)    => opened.sendText(text)
                case WebSocketFrame.Binary(bytes, _, _) => opened.sendBinary(bytes)
                case WebSocketFrame.Close(code, reason) => opened.close(code, reason)
                case WebSocketFrame.Ping(payload)       => opened.ping(payload)
                case WebSocketFrame.Pong(payload)       => opened.pong(payload)
            catch case _: WebSocketException if shutdown.isCancelled => ()
        }.foreachDrop
      o.autoPing.foreach: (every, ping) =>
        Future:
          while true do
            AsyncOperations.sleep(every.toMillis)
            opened.ping(ping.payload)
      val stopping = Future:
        shutdown.join()
        opened.close(1001, "Endpoint unavailable")
      // Whichever is done first: the pipe, having sent all it had to, or the reading, the other end having closed the
      // socket. The rest is stopped as the group is left. A socket closed for a server that is stopping is read until
      // the other end has closed it.
      Async.either(reading, sending).awaitResult match
        case Left(done) =>
          val answering = done.get
          // Nothing was asked that is still to be answered.
          if !answering then opened.closeBack()
          // An endpoint that reads the closing too is given it, as the last of what is received.
          val closing =
            if o.decodeCloseRequests then
              val (code, reason) = opened.closedWith.getOrElse((1005, ""))
              Some(read(WebSocketFrame.Close(code, reason)))
            else None
          val ending = Future:
            closing.foreach(received.send)
            received.close()
          def ended(sent: Try[Unit]): Unit = sent match
            case Failure(_: IOException) => () // the other end went without waiting for what it asked
            case sent                    => sent.get
          if answering then
            val late = Future(AsyncOperations.sleep(opened.closingTime))
            Async.select(
              sending.handle(ended),
              readAll.asFuture.handle(_ => ()),
              stopping.handle(_ => ()),
              late.handle(_ => ())
            )
          else Async.select(sending.handle(ended), ending.handle(_.get))
        case Right(sent) => if shutdown.isCancelled then reading.awaitResult.get else sent.get
      opened.closeBack()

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
      scope: Scope,
      length: Option[Long]
  ) extends ServerRequest:
    def connectionInfo: ConnectionInfo = ConnectionInfo(None, None, Some(request.scheme == "https"))
    def underlying: Any = request
    def pathSegments: List[String] = uri.pathSegments.segments.map(_.v).filter(_.nonEmpty).toList
    def queryParameters: QueryParams = uri.params
    // A web socket is asked for with CONNECT over HTTP/2, and is an endpoint of GET whichever way it was asked for.
    def method: Method = Method(if WebSocket.asked(request) then "GET" else request.method)
    // The host is the request's authority, and the length of its body what the request said it is: tapir is told
    // each as the header it came as.
    val headers: Seq[Header] =
      (if request.authority.isEmpty then Nil else Seq(Header("Host", request.authority))) ++
        length.map(length => Header("Content-Length", length.toString)) ++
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

    // The whole of the body. One that ended before the length it said is told to tapir as that, which answers it as
    // a body it could not read, and gives no part of it to an endpoint.
    private def all(request: ServerRequest, most: Long)(using Async): Array[Byte] =
      val source = body(request)
      val declared = request.asInstanceOf[Request].length
      var came = 0L
      val counted = new ByteSource:
        def readOrNull()(using Async): Bytes | Null =
          val chunk = source.readOrNull()
          if chunk != null then came += chunk.size
          chunk
      try Http1.all(counted, most)
      catch
        case e: HttpException if e.status == 400 && declared.exists(came < _) =>
          throw IncompleteRequestBodyException(came, declared.get)

    def toRaw[R](request: ServerRequest, bodyType: RawBodyType[R], maxBytes: Option[Long]): Direct[RawValue[R]] =
      def bytes = all(request, maxBytes.getOrElse(Long.MaxValue))
      bodyType match
        // In the charset the request says its body is in, where it says, and else the endpoint's.
        case RawBodyType.StringBody(charset) =>
          RawValue(new String(bytes, RequestBody.requestCharset(request).getOrElse(charset)))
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
      val stream: Stream[Bytes] = maxBytes match
        case None       => source.reads
        case Some(most) =>
          var read = 0L
          Stream.untilNull:
            val bytes = source.readOrNull()
            if bytes != null then
              read += bytes.size
              if read > most then throw StreamMaxLengthExceededException(most)
            bytes
      stream.asInstanceOf[streams.BinaryStream]

  private final class ResponseBodies(scope: Scope, async: Async, shutdown: CancelSignal)(using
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

    // The part of a stream that is asked for: from where it starts, and as much as it is long.
    private def ranged(range: InputStreamRange): Array[Byte] =
      val stream = range.inputStreamFromRangeStart()
      range.range.map(_.contentLength) match
        case None         => all(stream)
        case Some(length) =>
          try stream.readNBytes(math.min(length, Int.MaxValue.toLong).toInt)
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
        case RawBodyType.InputStreamRangeBody   => HttpBody.Bytes(ranged(v))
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
      case (RawBodyType.InputStreamRangeBody, range: InputStreamRange) => ranged(range)
      case (RawBodyType.FileBody, range: FileRange)                    => PlatformFiles.all(range.file)(using async)
      case _ => notYet("A part that is of several parts itself")

    def fromStreamValue(
        v: streams.BinaryStream,
        headers: HasHeaders,
        format: CodecFormat,
        charset: Option[Charset]
    ): HttpBody =
      HttpBody.Streamed(v.asInstanceOf[Stream[Bytes]], headers.contentLength)

    def fromWebSocketPipe[REQ, RESP](
        pipe: streams.Pipe[REQ, RESP],
        o: WebSocketBodyOutput[streams.Pipe[REQ, RESP], REQ, RESP, ?, GearsStreams]
    ): HttpBody =
      HttpBody.Upgrade(new Socket(opened => piped(pipe.asInstanceOf[Stream[REQ] => Stream[RESP]], o, opened, shutdown)))

  private object Listener extends BodyListener[Direct, HttpBody]:
    def onComplete(body: HttpBody)(cb: Try[Unit] => Direct[Unit]): Direct[HttpBody] =
      HttpBody.Listened(body, result => cb(result))
