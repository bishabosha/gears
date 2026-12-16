package gears.async.http

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.Resolving
import gears.async.streams.ByteSource
import gears.async.streams.Pool
import gears.async.streams.Scope
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp
import gears.async.tls.Tls
import gears.async.tls.TlsClient
import gears.async.tls.TlsContext

import java.io.IOException
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*

import language.experimental.captureChecking
import caps.unsafe.unsafeAssumePure

/** A client of HTTP over the streams' connections, plain and secured.
  * {{{
  * Scope:
  *   val client = HttpClient()
  *   val request = HttpRequest("GET", "https", "example.org", "/", Nil, HttpBody.Empty)
  *   val page = Scope(Http1.all(client.send(request).body))
  * }}}
  * It speaks HTTP/1.1, and keeps the connection of a request that was answered to its end for the next request to the
  * same server (`HttpClient.Settings`), for as long as the scope the client was made in.
  */
final class HttpClient private (
    tls: TlsClient^,
    compressed: Boolean,
    settings: HttpClient.Settings,
    pool: Pool[HttpClient.Key, HttpClient.Kept]^,
    connections: AtomicInteger
)(using
    io: Io[IpStreams & Resolving],
    support: StreamApp.IoSupport
):

  /** How many connections it has opened for its requests, so far. */
  def opened: Int = connections.get()

  /** A connection to where `request` is to be sent, secured if its scheme is `https`. */
  private def connect(request: HttpRequest[?])(using s: Scope^, a: Async^): Connection^{s, this} =
    val secure = HttpClient.secure(request)
    val (host, port) = HttpClient.hostAndPort(request.authority, if secure then 443 else 80)
    if secure then tls.connect(host, port) else tcp.connect(host, port)

  /** Sends `request`, which has no body and asks for the connection to be given over to `protocol`, and gives the head
    * of what the server answers, and the connection, which is the other protocol's if the answer is 101: with whatever
    * the server sent after its head. The connection is closed when the scope ends.
    */
  private[http] def upgrade(request: HttpRequest[?], protocol: String)(using
      s: Scope^,
      a: Async^
  ): HttpClient.Upgraded^{s, this} =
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
      new HttpClient.Upgraded(head, http.upgraded())

  /** Sends `request` to its authority, over a connection that is secured if its scheme is `https`, and gives its
    * response, whose body is read within the scope. When the scope ends, the connection is kept for another request if
    * the body was read to its end and the server keeps it too; a body that was left is not waited for, and its
    * connection is closed at once, as is that of a request that failed.
    *
    * The connection may be one that was kept, and that the server has closed since, which only using it tells. A
    * request that fails so, before any of its response came, is sent again over a new connection, if it can be: if its
    * body is at hand to send again, and it is a request that changes nothing by being made twice (`GET`, `HEAD`, `PUT`,
    * `DELETE`, `OPTIONS`). Any other fails as it failed.
    *
    * Unless the client was made not to, or the request says itself what it accepts (`Accept-Encoding`), the response is
    * asked for compressed, and its body is given as it was before it was compressed.
    */
  def send[C^](request: HttpRequest[HttpBody^{C}])(using s: Scope^, a: Async^): HttpResponse[ByteSource^{s, this}] =
    val secure = HttpClient.secure(request)
    val (host, port) = HttpClient.hostAndPort(request.authority, if secure then 443 else 80)
    val key = (secure, host.toLowerCase, port)
    val again = HttpClient.Repeatable(request.method) && (request.body match
      case HttpBody.Empty | HttpBody.Bytes(_) => true
      case _                                  => false)
    try attempt(key, request, fresh = false, again)
    catch case stale: HttpClient.Stale => attempt(key, request, fresh = true, again = false)

  private def attempt[C^](key: HttpClient.Key, request: HttpRequest[HttpBody^{C}], fresh: Boolean, again: Boolean)(using
      s: Scope^,
      a: Async^
  ): HttpResponse[ByteSource^{s, this}] =
    // The head is the caller's to keep, and the body the scope's: they leave the attempt apart.
    var head: HttpResponse[Unit] | Null = null
    val body: ByteSource^{s, this} = Scope.extend(attempted(key, request, fresh, again, answer => head = answer))
    head.nn.copy(body = body)

  private def attempted[C^](
      key: HttpClient.Key,
      request: HttpRequest[HttpBody^{C}],
      fresh: Boolean,
      again: Boolean,
      told: HttpResponse[Unit] => Unit
  )(using s: Scope^, a: Async^): ByteSource^{s, this} =
    val lease = pool.lease(key, fresh)
    val http = lease.value.http
    val connection = lease.value.connection
    var answered = false
    var keepable = false
    // Before the lease is given back: whether its connection is one to keep, and if not, whether to wait for it.
    Scope.bracket(lease) { lease =>
      val kept = lease.value
      if answered && keepable && !kept.http.bodyUnread && !kept.http.connectionEnded then
        kept.connection.readWithin(null)
        lease.keep()
      else if !answered || kept.http.bodyUnread then kept.connection.abandon()
    }
    val asking =
      if !compressed || request.header("Accept-Encoding").nonEmpty then request
      else request.copy(headers = request.headers :+ Header("Accept-Encoding", "gzip, deflate"))
    val before = http.bytesReceived
    connection.readWithin(settings.responseTimeout)
    val (response, kept) =
      try HttpClient.exchange(http, asking, keep = settings.kept > 0)
      catch
        case e: IOException if lease.reused && again && http.bytesReceived == before => throw new HttpClient.Stale(e)
    answered = true
    keepable = kept
    connection.readWithin(settings.bodyTimeout)
    val coded =
      if asking eq request then None
      else response.header("Content-Encoding").map(_.trim).filter(ContentEncoding.known)
    coded match
      case None =>
        told(response.copy(body = ()))
        response.body
      case Some(_) =>
        told(
          response.copy(headers = response.headers.filterNot(_.name.equalsIgnoreCase("Content-Encoding")), body = ())
        )
        Scope.bracket(ContentEncoding.decode(response.body))(_.close())

object HttpClient:

  /** How a client waits for a server, and what it keeps.
    *
    * @param responseTimeout
    *   how long each read waits for a server while its response is not yet begun, or `null` for as long as it takes
    * @param bodyTimeout
    *   how long each read of a response's body waits for more, or `null`, which is the default, as a response may be
    *   one that is sent as things happen
    * @param kept
    *   how many connections to one server wait at once to be used again: with 0 none is kept, and each request is sent
    *   over a connection of its own
    * @param idleTimeout
    *   how long a connection waits to be used again before it is closed
    */
  final case class Settings(
      responseTimeout: FiniteDuration | Null = 60.seconds,
      bodyTimeout: FiniteDuration | Null = null,
      kept: Int = 8,
      idleTimeout: FiniteDuration = 30.seconds
  )

  /** Where a connection is to: whether it is secured, the host, and the port. */
  private[http] type Key = (Boolean, String, Int)

  /** What a server answered a request to change protocol with, and the connection. */
  private[http] final class Upgraded(val head: ResponseHead, val connection: Connection^)

  /** A connection as it is kept: with what was read from it and not yet taken. Whoever has the lease of it has it. */
  private[http] final class Kept(val connection: Connection, val http: Http1)

  /** A request failed on a connection that had been kept, before any of its response came. */
  private final class Stale(cause: IOException) extends IOException(cause)

  /** The requests that change nothing by being made twice. */
  private val Repeatable = Set("GET", "HEAD", "PUT", "DELETE", "OPTIONS")

  private def secure(request: HttpRequest[?]): Boolean = request.scheme.toLowerCase match
    case "https" => true
    case "http"  => false
    case other   => throw new IllegalArgumentException(s"Not a scheme that is spoken: `$other`")

  /** A client whose secured connections are set up with `context`, by default the platform's own: for as long as the
    * scope it is made in, at whose end the connections it kept are closed. With `compressed`, which it is unless told,
    * it asks for responses compressed and reads them (see `send`).
    */
  def apply(
      context: TlsContext = TlsContext.system,
      compressed: Boolean = true,
      settings: Settings = Settings()
  )(using
      io: Io[IpStreams & Resolving],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): HttpClient^{s} =
    val tls = Tls.client(context)
    val opened = AtomicInteger(0)
    val pool = Pool[Key, Kept](settings.idleTimeout, settings.kept) { (secure, host, port) =>
      val connection = if secure then tls.connect(host, port) else tcp.connect(host, port)
      opened.incrementAndGet()
      // Trusted: the connection is of a scope of the pool's own, which lasts as long as any lease of it does.
      val kept: Connection = unsafeAssumePure(connection)
      new Kept(kept, new Http1(kept))
    }
    new HttpClient(tls, compressed, settings, pool, opened)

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

  /** One request and the head of its response, over `http`, and whether the connection is one for another request once
    * the response's body is read: which the server is told it is not, without `keep`.
    */
  private[http] def exchange[C^](http: Http1^, request: HttpRequest[HttpBody^{C}], keep: Boolean)(using
      Async^
  ): (HttpResponse[ByteSource^{http}], Boolean) =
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
      (if keep then Nil else Seq(Header("Connection", "close")))
    http.writeRequestHead(RequestHead(request.method, if request.target.isEmpty then "/" else request.target, headers))
    if bodiless then request.body.written(scala.util.Success(()))
    else request.body.writeTo(http.bodySink(length))
    // What comes before the response itself, as a server's leave to go on, is passed over.
    var head = http.readResponseHead()
    while head.status < 200 do head = http.readResponseHead()
    val response = HttpResponse(
      head.status,
      head.headers.filterNot(header => HttpServer.Own.exists(header.name.equalsIgnoreCase)),
      http.responseBody(request.method, head)
    )
    (response, keep && Http1.keptAlive(head.version, head.headers))
