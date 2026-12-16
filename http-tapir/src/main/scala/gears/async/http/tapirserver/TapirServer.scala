package gears.async.http.tapirserver

import gears.async.http.Http1
import gears.async.http.HttpBody
import gears.async.http.HttpException
import gears.async.http.HttpHandler
import gears.async.http.HttpRequest
import gears.async.http.HttpResponse
import gears.async.http.direct.Direct
import gears.async.http.direct.DirectMonad
import gears.async.http.direct.GearsStreams
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Stream

import java.io.ByteArrayInputStream
import java.io.InputStream
import java.nio.ByteBuffer
import java.nio.charset.Charset
import scala.util.Try

import sttp.capabilities.Streams
import sttp.model.HasHeaders
import sttp.model.Header
import sttp.model.Method
import sttp.model.QueryParams
import sttp.model.Uri
import sttp.monad.MonadError
import sttp.tapir.AttributeKey
import sttp.tapir.AttributeMap
import sttp.tapir.CodecFormat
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

/** Tapir's endpoints as what an `HttpServer` serves: their logic is of the effect `Direct`, and a body that is streamed
  * is one of gears' streams (`GearsStreams`).
  * {{{
  * val hello = endpoint.get.in("hello").out(stringBody).serverLogicSuccess[Direct](_ => "hello")
  * Scope(HttpServer.serve(tcp.bind(address), TapirServer.handler(List(hello))))
  * }}}
  * It makes requests and responses of tapir's out of those of `gears.async.http`, and nothing else. Bodies of files and
  * of several parts are not taken or made yet, nor are web sockets.
  */
object TapirServer:

  /** The interceptors tapir gives a server that asks for nothing else: its answers to what no endpoint takes, and to
    * what fails.
    */
  def interceptors: List[Interceptor[Direct]] = new CustomiseInterceptors[Direct, Any](_ => ()).interceptors

  /** A handler that answers each request with what `endpoints` make of it, and one that none of them takes with 404.
    */
  def handler(
      endpoints: List[ServerEndpoint[GearsStreams, Direct]],
      interceptors: List[Interceptor[Direct]] = interceptors
  ): HttpHandler =
    given MonadError[Direct] = DirectMonad
    given BodyListener[Direct, HttpBody] = Listener
    val interpreter = new ServerInterpreter[GearsStreams, Direct, HttpBody, GearsStreams](
      _ => endpoints,
      RequestBodies,
      ResponseBodies,
      interceptors,
      _ => ()
    )
    HttpHandler: (head, body) =>
      val request = head.copy(body = body)
      interpreter(Request(request, uri(request), AttributeMap.Empty)) match
        case RequestResult.Response(response, _) =>
          HttpResponse(
            response.code.code,
            response.headers.map(header => gears.async.http.Header(header.name, header.value)),
            response.body.getOrElse(HttpBody.Empty)
          )
        case RequestResult.Failure(_) => HttpResponse(404)

  /** Where `request` was sent, as its scheme, its authority and its target say. */
  private def uri(request: HttpRequest[ByteSource]): Uri =
    val target = request.target
    val text =
      if target.startsWith("/") then
        s"${request.scheme}://${if request.authority.isEmpty then "localhost" else request.authority}$target"
      else if target == "*" then s"${request.scheme}://localhost/"
      else target
    Uri.parse(text).getOrElse(throw new HttpException(s"Not what a request can ask for: `${target.take(80)}`"))

  private final case class Request(request: HttpRequest[ByteSource], uri: Uri, attributes: AttributeMap)
      extends ServerRequest:
    def protocol: String = "HTTP/1.1"
    def connectionInfo: ConnectionInfo = ConnectionInfo(None, None, Some(request.scheme == "https"))
    def underlying: Any = request
    def pathSegments: List[String] = uri.pathSegments.segments.map(_.v).filter(_.nonEmpty).toList
    def queryParameters: QueryParams = uri.params
    def method: Method = Method(request.method)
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

  private object RequestBodies extends RequestBody[Direct, GearsStreams]:
    val streams: Streams[GearsStreams] = GearsStreams

    private def body(request: ServerRequest) = request.underlying.asInstanceOf[HttpRequest[ByteSource]].body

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
        case RawBodyType.FileBody         => notYet("A body that is a file")
        case _: RawBodyType.MultipartBody => notYet("A body of several parts")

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

  private object ResponseBodies extends ToResponseBody[HttpBody, GearsStreams]:
    val streams: Streams[GearsStreams] = GearsStreams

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
        case RawBodyType.InputStreamBody      => HttpBody.Bytes(all(v))
        case RawBodyType.InputStreamRangeBody => HttpBody.Bytes(all(v.inputStreamFromRangeStart()))
        case RawBodyType.FileBody             => notYet("A body that is a file")
        case _: RawBodyType.MultipartBody     => notYet("A body of several parts")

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
    ): HttpBody = notYet("A web socket")

  private object Listener extends BodyListener[Direct, HttpBody]:
    def onComplete(body: HttpBody)(cb: Try[Unit] => Direct[Unit]): Direct[HttpBody] =
      HttpBody.Listened(body, result => cb(result))
