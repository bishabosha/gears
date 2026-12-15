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
final class HttpClient private (tls: TlsClient, compressed: Boolean)(using
    io: Io[IpStreams & Resolving],
    support: StreamApp.IoSupport
):

  /** A connection to where `request` is to be sent, secured if its scheme is `https`. */
  private def connect(request: HttpRequest[?])(using Scope, Async): Connection =
    val secure = request.scheme.toLowerCase match
      case "https" => true
      case "http"  => false
      case other   => throw new IllegalArgumentException(s"Not a scheme that is spoken: `$other`")
    val (host, port) = HttpClient.hostAndPort(request.authority, if secure then 443 else 80)
    if secure then tls.connect(host, port) else tcp.connect(host, port)

  /** Sends `request`, which has no body and asks for the connection to be given over to `protocol`, and gives the head
    * of what the server answers, and the connection, which is the other protocol's if the answer is 101: with whatever
    * the server sent after its head. The connection is closed when the scope ends.
    */
  private[http] def upgrade(request: HttpRequest[?], protocol: String)(using Scope, Async): (ResponseHead, Connection) =
    Scope.extend:
      val http = new Http1(connect(request))
      val headers = Seq(Header("Host", request.authority)) ++
        request.headers.filterNot(header => HttpServer.Own.exists(header.name.equalsIgnoreCase)) ++
        Seq(Header("Connection", "Upgrade"), Header("Upgrade", protocol))
      http.writeRequestHead(
        RequestHead(request.method, if request.target.isEmpty then "/" else request.target, headers)
      )
      var head = http.readResponseHead()
      while head.status == 100 do head = http.readResponseHead()
      (head, http.upgraded())

  /** Sends `request` to its authority, over a connection that is secured if its scheme is `https`, and gives its
    * response, whose body is read within the scope: the connection is closed when the scope ends, and at once if the
    * request fails.
    *
    * Unless the client was made not to, or the request says itself what it accepts (`Accept-Encoding`), the response is
    * asked for compressed, and its body is given as it was before it was compressed.
    */
  def send(request: HttpRequest[HttpBody])(using Scope, Async): HttpResponse[ByteSource] = Scope.extend:
    val connection = connect(request)
    if !compressed || request.header("Accept-Encoding").nonEmpty then
      HttpClient.exchange(new Http1(connection), request)
    else
      val asking = request.copy(headers = request.headers :+ Header("Accept-Encoding", "gzip, deflate"))
      val response = HttpClient.exchange(new Http1(connection), asking)
      response.header("Content-Encoding").map(_.trim).filter(ContentEncoding.known) match
        case None    => response
        case Some(_) =>
          val body = Scope.bracket(ContentEncoding.decode(response.body))(_.close())
          response.copy(headers = response.headers.filterNot(_.name.equalsIgnoreCase("Content-Encoding")), body = body)

object HttpClient:

  /** A client whose secured connections are set up with `context`, by default the platform's own: for as long as the
    * scope it is made in. With `compressed`, which it is unless told, it asks for responses compressed and reads them
    * (see `send`).
    */
  def apply(context: TlsContext = TlsContext.system, compressed: Boolean = true)(using
      io: Io[IpStreams & Resolving],
      support: StreamApp.IoSupport
  )(using Scope, Async): HttpClient =
    new HttpClient(Tls.client(context), compressed)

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
