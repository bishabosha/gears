package gears.async.http

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.Resolving
import gears.async.io.SocketOptions
import gears.async.streams.ByteSource
import gears.async.streams.Bytes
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
  * It speaks HTTP/2 to a server that offers it as a connection is secured, with many requests at once over the one
  * connection, and HTTP/1.1 to the rest, where it keeps the connection of a request that was answered to its end for
  * the next request to the same server (`HttpClient.Settings`). It keeps them for as long as the scope it was made in.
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

  /** How many connections it has opened, so far: for its requests, and for what asked for one of its own, as a web
    * socket does where it is not a stream of a connection.
    */
  private[http] def opened: Int = connections.get()

  /** A connection to where `request` is to be sent, secured if its scheme is `https`. */
  private def connect[X^ >: {this}](request: HttpRequest[?])(using
      s: (Scope { type C = X })^,
      a: Async^
  ): Connection^{s, this} =
    val secure = HttpClient.secure(request)
    val (host, port) = HttpClient.hostAndPort(request.authority, if secure then 443 else 80)
    connections.incrementAndGet()
    if secure then tls.connect[X](host, port, settings.socket, settings.connectTimeout)
    else tcp.connect(host, port, settings.socket, settings.connectTimeout)

  /** Sends `request`, which has no body and asks for `protocol` to be spoken instead, and gives the head of what the
    * server answers, and a connection, which is the other protocol's if the answer is 101.
    *
    * To a server that speaks HTTP/2 and lets a stream be asked for as another protocol's (RFC 8441), over a connection
    * that this client's requests go over, it is a stream of that connection, which goes on carrying requests: the
    * stream is let go of when the scope ends. Otherwise it is a connection of its own, over HTTP/1.1, with `keyed` sent
    * too, and whatever the server sent after its head: closed when the scope ends. Where a connection was opened to
    * find out which the server speaks, and it speaks HTTP/1.1, that connection is the one.
    */
  private def upgrading[X^ >: {this}](request: HttpRequest[?], protocol: String, keyed: Seq[Header])(using
      s: (Scope { type C = X })^,
      a: Async^
  ): HttpClient.Upgraded^{s, this} =
    val secure = HttpClient.secure(request)
    val (host, port) = HttpClient.hostAndPort(request.authority, if secure then 443 else 80)
    // Only where a connection may speak HTTP/2 is one of the pool's looked at.
    val tunnelled: HttpClient.Upgraded^{s, this} | Null =
      if !(if secure then settings.http2 else settings.priorKnowledge) then null
      else
        Scope.extend:
          val lease = pool.lease((secure, host.toLowerCase, port))
          val http2 = lease.value.http2
          if http2 == null && lease.reused then
            // One that speaks HTTP/1.1 and was kept, which the server may have closed since: left to the requests it
            // was kept for.
            Scope.bracket[{pool}](lease)(_.keep())
            null
          else if http2 == null then
            // One that speaks HTTP/1.1, just opened: it is the other protocol's, and is not given back to be kept.
            upgradeOver(lease.value.http.nn, lease.value.connection, request, protocol, keyed)
          else
            Scope.bracket[{pool}](lease)(lease => if lease.value.http2.nn.usable then lease.keep())
            if !http2.tunnels() then null
            else
              val answer = Scope.bracket(http2.tunnel(request, protocol))(answer => http2.done(answer))
              // What agrees is told as HTTP/1.1 tells it, whichever way it was asked.
              val status = if answer.status / 100 == 2 then 101 else answer.status
              new HttpClient.Upgraded(ResponseHead(status, answer.headers), answer.connection, stream = true)
    if tunnelled != null then tunnelled
    else upgradeConnection[X](request, protocol, keyed)

  private def upgradeConnection[X^ >: {this}](request: HttpRequest[?], protocol: String, keyed: Seq[Header])(using
      s: (Scope { type C = X })^,
      a: Async^
  ): HttpClient.Upgraded^{s, this} =
    Scope.extend[{this}]:
      val connection = connect[{X, s}](request)
      connection.writeWithin(settings.writeTimeout)
      upgradeOver(new Http1(connection), connection, request, protocol, keyed)

  // Over `http`, which is of `connection`.
  private def upgradeOver(
      http: Http1^,
      connection: Connection^,
      request: HttpRequest[?],
      protocol: String,
      keyed: Seq[Header]
  )(using Async^): HttpClient.Upgraded^{http} =
    val headers = Seq(Header("Host", request.authority)) ++
      request.headers.filterNot(header => HttpServer.Own.exists(header.name.equalsIgnoreCase)) ++ keyed ++
      Seq(Header("Connection", "Upgrade"), Header("Upgrade", protocol))
    var answered = false
    try
      // The server has the time to answer in that it has for any request, and what is spoken after has its own.
      connection.readWithin(settings.responseTimeout)
      http.writeRequestHead(
        RequestHead(request.method, if request.target.isEmpty then "/" else request.target, headers)
      )
      var head = http.readResponseHead()
      while head.status == 100 do head = http.readResponseHead()
      connection.readWithin(null)
      answered = true
      new HttpClient.Upgraded(head, http.upgraded())
    finally if !answered then connection.abandon() // whose end is not waited for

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
  def send[C^](request: HttpRequest[HttpBody^{C}])(using s: Scope^, a: Async^): HttpResponse[ReceivedBody^{s, this}] =
    val secure = HttpClient.secure(request)
    val (host, port) = HttpClient.hostAndPort(request.authority, if secure then 443 else 80)
    val key = (secure, host.toLowerCase, port)
    // A body that is at hand can be sent again: of a request that changes nothing by being made twice, or of any that
    // the server said it did not take, as one that speaks HTTP/2 can.
    val replayable = request.body match
      case HttpBody.Empty | HttpBody.Bytes(_) => true
      case _                                  => false
    val again = HttpClient.Repeatable(request.method) && replayable
    try attempt(key, request, fresh = false, again, replayable)
    catch case stale: HttpClient.Stale => attempt(key, request, fresh = true, again = false, replayable = false)

  private def attempt[C^](
      key: HttpClient.Key,
      request: HttpRequest[HttpBody^{C}],
      fresh: Boolean,
      again: Boolean,
      replayable: Boolean
  )(using
      s: Scope^,
      a: Async^
  ): HttpResponse[ReceivedBody^{s, this}] =
    // The head is the caller's to keep, and the body the scope's: they leave the attempt apart.
    var head: HttpResponse[Unit] | Null = null
    val body: ReceivedBody^{s, this} =
      Scope.extend(attempted(key, request, fresh, again, replayable, answer => head = answer))
    head.nn.copy(body = body)

  private def attempted[C^](
      key: HttpClient.Key,
      request: HttpRequest[HttpBody^{C}],
      fresh: Boolean,
      again: Boolean,
      replayable: Boolean,
      told: HttpResponse[Unit] => Unit
  )(using s: Scope^, a: Async^): ReceivedBody^{s, this} =
    val lease = pool.lease(key, fresh)
    val asking =
      if !compressed || request.header("Accept-Encoding").nonEmpty then request
      else request.copy(headers = request.headers :+ Header("Accept-Encoding", "gzip, deflate"))
    val http2 = lease.value.http2
    var status = 0
    var headers = Seq.empty[Header]
    val body: ReceivedBody^{s, this} =
      if http2 != null then
        // A connection that carries many requests at once: kept for as long as it will take another.
        Scope.bracket[{pool}](lease)(lease => if lease.value.http2.nn.usable then lease.keep())
        val exchanged =
          try http2.exchange(asking)
          catch case e: Http2Refused if replayable => throw new HttpClient.Stale(e)
        val answer = Scope.bracket(exchanged)(answer => http2.done(answer))
        status = answer.status
        headers = answer.headers
        answer.body
      else
        val http = lease.value.http.nn
        val connection = lease.value.connection
        var answered = false
        var keepable = false
        // Before the lease is given back: whether its connection is one to keep, and if not, whether to wait for it.
        Scope.bracket[{pool}](lease) { lease =>
          val kept = lease.value
          val http = kept.http.nn
          if answered && keepable && !http.bodyUnread && !http.connectionEnded then
            kept.connection.readWithin(null)
            lease.keep()
          else if !answered || http.bodyUnread then kept.connection.abandon()
        }
        val before = http.bytesReceived
        connection.readWithin(settings.responseTimeout)
        val (response, kept) =
          try HttpClient.exchange(http, asking, keep = settings.kept > 0)
          catch
            case e: IOException if lease.reused && again && http.bytesReceived == before =>
              throw new HttpClient.Stale(e)
        answered = true
        keepable = kept
        connection.readWithin(settings.bodyTimeout)
        status = response.status
        headers = response.headers
        response.body
    val coded =
      if asking eq request then None
      else Http1.header(headers, "Content-Encoding").map(_.trim).filter(ContentEncoding.known)
    coded match
      case None =>
        told(HttpResponse(status, headers, ()))
        body
      case Some(_) =>
        told(HttpResponse(status, headers.filterNot(_.name.equalsIgnoreCase("Content-Encoding")), ()))
        ReceivedBody(ContentEncoding.decode(body), body)

object HttpClient:

  extension [Y^](client: HttpClient^{Y})
    /** As `upgrading`, in the client's scope or one within it. */
    private[http] def upgrade[X^ >: Y](request: HttpRequest[?], protocol: String, keyed: Seq[Header] = Nil)(using
        s: (Scope { type C = X })^,
        a: Async^
    ): Upgraded^{s, client} = client.upgrading[X](request, protocol, keyed)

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
    * @param http2
    *   whether a server is offered HTTP/2 as its connection is secured, and spoken to in it if it takes it: many
    *   requests at once over one connection. The context's own protocols are then left out, for `h2` and `http/1.1`
    * @param priorKnowledge
    *   whether HTTP/2 is spoken over connections that are not secured, which is for servers known to speak it: there is
    *   no asking
    * @param socket
    *   what each connection's socket opens with, as TCP's own keepalive (`SocketOption.KeepAlive`): one the backend has
    *   not fails the request
    * @param keepAlive
    *   how long a server that speaks HTTP/2 may say nothing, while a response of its is waited for, before it is asked
    *   whether it is there (a ping), and how long it then has to say anything: after which the connection is given up,
    *   and all that wait on it fail. With `null`, which is the default, it is not asked, and a server that went without
    *   a word is found out by the timeouts, or by the socket's keepalive
    * @param connectTimeout
    *   how long a connection has to be made in, to whichever of the server's addresses answers, and, where it is
    *   secured, to be secured in: the whole of it. What is not made in time fails the request, with an `IOException`
    *   where no address answered, and a `TimeoutException` where one did and was not secured in time
    * @param writeTimeout
    *   how long a server has to take something of a request, each time it is sent some: one that takes nothing in that
    *   time fails the request with a `TimeoutException`, and its connection is reset. With `null`, which is the
    *   default, a server that stops reading is waited on
    * @param http2Limits
    *   how much a server that speaks HTTP/2 may send of what asks for nothing, before its connection is given up
    */
  final case class Settings(
      responseTimeout: FiniteDuration | Null = 60.seconds,
      bodyTimeout: FiniteDuration | Null = null,
      kept: Int = 8,
      idleTimeout: FiniteDuration = 30.seconds,
      http2: Boolean = true,
      priorKnowledge: Boolean = false,
      socket: SocketOptions = SocketOptions.default,
      keepAlive: FiniteDuration | Null = null,
      connectTimeout: FiniteDuration = 30.seconds,
      writeTimeout: FiniteDuration | Null = null,
      http2Limits: Http2Limits = Http2Limits()
  )

  /** Where a connection is to: whether it is secured, the host, and the port. */
  private[http] type Key = (Boolean, String, Int)

  /** What a server answered a request to change protocol with, and the connection. */
  private[http] final class Upgraded(val head: ResponseHead, val connection: Connection^, val stream: Boolean = false)

  /** A connection as it is kept: with what was read from it and not yet taken. Whoever has the lease of it has it. */
  private[http] final class Kept(val connection: Connection, val http: Http1 | Null, val http2: Http2 | Null)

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
    // The connections of requests offer HTTP/2 where it is wanted. Those that are to be another protocol's, as a web
    // socket's, are asked for over HTTP/1.1, which is all they offer.
    val plain = Tls.client(if settings.http2 then context.protocols("http/1.1") else context)
    val tls = if settings.http2 then Tls.client(context.protocols("h2", "http/1.1")) else plain
    val opened = AtomicInteger(0)
    // The clients it opens with were opened in this scope before it, and so outlast it.
    val pool = Pool.trusted[Key, Kept](
      settings.idleTimeout,
      settings.kept,
      // Over HTTP/2, as many requests at once as the server takes: beyond that another connection is opened.
      capacity = kept => if kept.http2 == null then 1 else math.max(2, kept.http2.nn.atOnce)
    ) { (secure, host, port) =>
      // Trusted, of each: the connection is of a scope of the pool's own, which lasts as long as any lease of it does.
      val (kept: Connection, second) =
        if secure then
          val secured = tls.connect(host, port, settings.socket, settings.connectTimeout)
          (unsafeAssumePure(secured), secured.protocol.contains("h2"))
        else
          (unsafeAssumePure(tcp.connect(host, port, settings.socket, settings.connectTimeout)), settings.priorKnowledge)
      opened.incrementAndGet()
      kept.writeWithin(settings.writeTimeout)
      if second then
        val http2 = new Http2(kept, client = true, Bytes.empty, 64 * 1024)
        http2.within(settings.responseTimeout, settings.bodyTimeout)
        http2.pinging(settings.keepAlive)
        http2.sendingWithin(settings.writeTimeout)
        http2.limiting(settings.http2Limits)
        new Kept(kept, null, http2)
      else new Kept(kept, new Http1(kept), null)
    }
    new HttpClient(plain, compressed, settings, pool, opened)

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
  ): (HttpResponse[ReceivedBody^{http}], Boolean) =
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
    http.writeRequestHead(
      RequestHead(request.method, if request.target.isEmpty then "/" else request.target, headers),
      held = !bodiless && request.body.atHand != null
    )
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
