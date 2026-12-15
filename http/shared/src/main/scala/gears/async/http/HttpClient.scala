package gears.async.http

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.Resolving
import gears.async.streams.ByteSource
import gears.async.streams.Scope
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp
import gears.async.tls.Tls
import gears.async.tls.TlsClient
import gears.async.tls.TlsContext

/** A client of HTTP over the streams' connections, plain and secured.
  * {{{
  * Scope:
  *   val client = HttpClient()
  *   val request = HttpRequest("GET", "https", "example.org", "/", Nil, HttpBody.Empty)
  *   val page = Scope(Http1.all(client.send(request).body))
  * }}}
  * Each request is sent over a connection of its own, speaking HTTP/1.1.
  */
final class HttpClient private (tls: TlsClient)(using io: Io[IpStreams & Resolving], support: StreamApp.IoSupport):

  /** Sends `request` to its authority, over a connection that is secured if its scheme is `https`, and gives its
    * response, whose body is read within the scope: the connection is closed when the scope ends, and at once if the
    * request fails.
    */
  def send(request: HttpRequest[HttpBody])(using Scope, Async): HttpResponse[ByteSource] = Scope.extend:
    val secure = request.scheme.toLowerCase match
      case "https" => true
      case "http"  => false
      case other   => throw new IllegalArgumentException(s"Not a scheme that is spoken: `$other`")
    val (host, port) = HttpClient.hostAndPort(request.authority, if secure then 443 else 80)
    val connection = if secure then tls.connect(host, port) else tcp.connect(host, port)
    HttpClient.exchange(new Http1(connection), request)

object HttpClient:

  /** A client whose secured connections are set up with `context`, by default the platform's own: for as long as the
    * scope it is made in.
    */
  def apply(context: TlsContext = TlsContext.system)(using
      io: Io[IpStreams & Resolving],
      support: StreamApp.IoSupport
  )(using Scope, Async): HttpClient =
    new HttpClient(Tls.client(context))

  /** The host and the port of `authority`: `fallback`, where it names none. An IPv6 address is in brackets. */
  private[http] def hostAndPort(authority: String, fallback: Int): (String, Int) =
    val bracket = authority.lastIndexOf(']')
    val colon = authority.lastIndexOf(':')
    val (host, port) =
      if colon > bracket then (authority.substring(0, colon), authority.substring(colon + 1)) else (authority, "")
    val bare = if host.startsWith("[") && host.endsWith("]") then host.substring(1, host.length - 1) else host
    if bare.isEmpty || (port.nonEmpty && (port.length > 5 || !port.forall(_.isDigit))) then
      throw new IllegalArgumentException(s"Not where a request can be sent: `$authority`")
    (bare, if port.isEmpty then fallback else port.toInt)

  /** One request and the head of its response, over `http`, which is used for nothing after it. */
  private[http] def exchange(http: Http1, request: HttpRequest[HttpBody])(using Async): HttpResponse[ByteSource] =
    val length = request.body.length
    val bodiless = length.contains(0L)
    val framing =
      if bodiless then Nil
      else
        length.fold(Seq(Header("Transfer-Encoding", "chunked")))(length =>
          Seq(Header("Content-Length", length.toString))
        )
    val headers = Seq(Header("Host", request.authority)) ++
      request.headers.filterNot(header => HttpServer.Own.exists(header.name.equalsIgnoreCase)) ++ framing ++
      Seq(Header("Connection", "close"))
    http.writeRequestHead(RequestHead(request.method, if request.target.isEmpty then "/" else request.target, headers))
    if bodiless then request.body.written(scala.util.Success(()))
    else request.body.writeTo(http.bodySink(length))
    // What comes before the response itself, as a server's leave to go on, is passed over.
    var head = http.readResponseHead()
    while head.status < 200 do head = http.readResponseHead()
    HttpResponse(
      head.status,
      head.headers.filterNot(header => HttpServer.Own.exists(header.name.equalsIgnoreCase)),
      http.responseBody(request.method, head)
    )
