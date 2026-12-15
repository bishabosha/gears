package gears.async.http.sttpclient

import gears.async.Async
import gears.async.http.Http1
import gears.async.http.HttpBody
import gears.async.http.HttpClient
import gears.async.http.HttpRequest
import gears.async.http.direct.Direct
import gears.async.http.direct.DirectMonad
import gears.async.http.direct.GearsStreams
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.Resolving
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.tls.TlsContext

import java.nio.charset.Charset

import sttp.capabilities.Effect
import sttp.client4.*
import sttp.client4.internal.BodyFromResponseAs
import sttp.client4.internal.SttpFile
import sttp.client4.wrappers.FollowRedirectsBackend
import sttp.client4.ws.GotAWebSocketException
import sttp.client4.ws.NotAWebSocketException
import sttp.model.Header
import sttp.model.ResponseMetadata
import sttp.model.StatusCode
import sttp.monad.MonadError

/** A backend of sttp's client over an `HttpClient`: a request's `send` is of the effect `Direct`, and a body that is
  * streamed is one of gears' streams (`GearsStreams`).
  * {{{
  * Scope:
  *   val backend = GearsBackend()
  *   val response = basicRequest.get(uri"https://example.org").send(backend)
  * }}}
  * It makes requests and responses of `gears.async.http` out of sttp's, and nothing else. What a request says it
  * accepts compressed is left out, and left to the client under it, which asks for the response compressed and gives
  * its body as it was before (`HttpClient.send`). Bodies of files and of several parts are not sent yet, nor is a
  * response's stream handed out to be read after `send` has returned (`asStreamUnsafe`).
  */
final class GearsBackend private (client: HttpClient) extends StreamBackend[Direct, GearsStreams]:

  def monad: MonadError[Direct] = DirectMonad

  def close(): Direct[Unit] = ()

  def send[T](request: GenericRequest[T, GearsStreams & Effect[Direct]]): Direct[Response[T]] =
    val uri = request.uri
    val host = uri.host.getOrElse(throw new IllegalArgumentException(s"A request is sent to a host: `$uri` has none"))
    val named = if host.contains(':') then s"[$host]" else host
    val path = uri.pathToString
    val query = uri.queryToString
    val sent = HttpRequest(
      request.method.method,
      uri.scheme.getOrElse("http"),
      uri.port.fold(named)(port => s"$named:$port"),
      (if path.isEmpty then "/" else path) + (if query.isEmpty then "" else "?" + query),
      request.headers
        .filterNot(_.name.equalsIgnoreCase("Accept-Encoding"))
        .map(header => gears.async.http.Header(header.name, header.value)),
      GearsBackend.body(request.body)
    )
    Scope {
      val response = client.send(sent)
      val status = StatusCode(response.status)
      val headers = response.headers.map(header => Header(header.name, header.value))
      val read = GearsBackend.Bodies(request.response, ResponseMetadata(status, "", headers), Left(response.body))
      Response(read, status, "", headers, Nil, request.onlyMetadata)
    }

object GearsBackend:

  /** A backend over `client`, which follows redirects as sttp's backends do. */
  def apply(client: HttpClient): StreamBackend[Direct, GearsStreams] = FollowRedirectsBackend(new GearsBackend(client))

  /** A backend over a client of its own, whose secured connections are set up with `context`, by default the platform's
    * own: for as long as the scope it is made in.
    */
  def apply(context: TlsContext = TlsContext.system)(using
      io: Io[IpStreams & Resolving],
      support: StreamApp.IoSupport
  )(using Scope, Async): StreamBackend[Direct, GearsStreams] =
    apply(HttpClient(context))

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
    case _: FileBody         => notYet("A body that is a file")
    case _: MultipartBody[?] => notYet("A body of several parts")

  private object Bodies extends BodyFromResponseAs[Direct, ByteSource, Unit, Stream[Chunk[Byte]]](using DirectMonad):
    protected def withReplayableBody(
        response: ByteSource,
        replayableBody: Either[Array[Byte], SttpFile]
    ): Direct[ByteSource] =
      replayableBody match
        case Left(bytes) => Http1.bytes(bytes)
        case Right(_)    => notYet("A response kept in a file")
    protected def regularIgnore(response: ByteSource): Direct[Unit] =
      while response.readOrNull() != null do ()
    protected def regularAsByteArray(response: ByteSource): Direct[Array[Byte]] = Http1.all(response)
    protected def regularAsFile(response: ByteSource, file: SttpFile): Direct[SttpFile] =
      notYet("A response kept in a file")
    protected def regularAsStream(response: ByteSource): Direct[(Stream[Chunk[Byte]], () => Direct[Unit])] =
      (response.reads, () => ())
    protected def handleWS[T](
        responseAs: GenericWebSocketResponseAs[T, ?],
        meta: ResponseMetadata,
        ws: Unit
    ): Direct[T] = notYet("A web socket")
    protected def cleanupWhenNotAWebSocket(response: ByteSource, e: NotAWebSocketException): Direct[Unit] = ()
    protected def cleanupWhenGotWebSocket(response: Unit, e: GotAWebSocketException): Direct[Unit] = ()
