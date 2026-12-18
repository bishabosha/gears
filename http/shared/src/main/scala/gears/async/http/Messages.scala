package gears.async.http

import gears.async.Async
import gears.async.io.IpSocketAddress
import gears.async.io.UnixAddress
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.Connection
import gears.async.tls.SecureConnection

import scala.util.Try

import language.experimental.captureChecking

/** A request, whatever version of HTTP carries it: its method, the scheme and the authority it is sent to (`https`, and
  * `example.org:8443`), what it asks for there (a path, and a query if it has one), and its headers, which say nothing
  * of how the body is framed, nor of the connection, nor name the host again: those are for whoever speaks the version
  * of HTTP to write.
  *
  * Its body is a `ByteSource` where it has been received, to be read to its end or as much of it as is wanted, and an
  * `HttpBody` where it is to be sent.
  */
final case class HttpRequest[+B](
    method: String,
    scheme: String,
    authority: String,
    target: String,
    headers: Seq[Header],
    body: B
):
  def header(name: String): Option[String] = Http1.header(headers, name)

/** A response: its status and its headers, as a request's are, and its body, as a request's is. */
final case class HttpResponse[+B](status: Int, headers: Seq[Header], body: B):
  def header(name: String): Option[String] = Http1.header(headers, name)

object HttpResponse:
  /** A response of `status` with no body. */
  def apply(status: Int): HttpResponse[HttpBody] = HttpResponse(status, Nil, HttpBody.Empty)

/** A body as it is received: its bytes, and the headers that came after them, if any did (its "trailers"). */
trait ReceivedBody extends ByteSource:

  /** The headers that trailed the body, which a sender puts there for what it knows only once the body is sent: how it
    * went, or a sum of it. They are known when the body has been read to its end: there are none before, and none where
    * none came.
    */
  def trailers: Seq[Header]

object ReceivedBody:

  /** What trailed `source`, if it is a body that was received, or is one read some other way. */
  def trailers(source: ByteSource^): Seq[Header] = source match
    case received: ReceivedBody => received.trailers
    case _                      => Nil

  /** What is read from `source`, with what trailed `from`: for a body that is `from` read some other way. */
  def apply(source: ByteSource^, from: ByteSource^): ReceivedBody^{source, from} = new ReceivedBody:
    def readOrNull()(using Async^): Chunk[Byte] | Null = source.readOrNull()
    def trailers: Seq[Header] = ReceivedBody.trailers(from)

/** What a request has for a body where it is its head alone: no body is there to be read from it. */
sealed trait NoBody

case object NoBody extends NoBody

/** What is known of the connection a request came over: where from, the version of HTTP spoken over it (`HTTP/1.1` or
  * `HTTP/2`), which is the connection's and not a request's, and how it is secured, if it is. It is plain data, and may
  * be kept; what it has not been asked for while the connection was open it can no longer say, and the asking fails
  * with an `IOException`.
  */
final class ConnectionInfo private[http] (connection: Connection, val version: String):

  /** The address the request came to. */
  lazy val localAddress: IpSocketAddress | UnixAddress = connection.localAddress

  /** The address the request came from: the client's, or of whatever stands between, as a proxy does. */
  lazy val peerAddress: IpSocketAddress | UnixAddress = connection.peerAddress

  /** How the connection is secured, if it is. */
  lazy val tls: Option[TlsInfo] = connection match
    case secured: SecureConnection =>
      Some(new TlsInfo(secured.version, secured.cipher, secured.protocol, secured.peerCertificate))
    case _ => None

private[http] object ConnectionInfo:
  /** Of `connection`. Trusted: it is asked only what it is, and not read or written. */
  def of(connection: Connection^, version: String): ConnectionInfo =
    new ConnectionInfo(caps.unsafe.unsafeAssumePure(connection), version)

/** How a connection is secured: the version of TLS and the cipher suite, as the library names them, and the application
  * protocol agreed on (ALPN), if any was.
  */
final class TlsInfo private[http] (
    val version: String,
    val cipher: String,
    val protocol: Option[String],
    certificate: Option[Array[Byte]]
):
  /** The client's own certificate, as it is encoded (DER), if it gave one, which it does where the server asks
    * (`TlsContext.requiringClientCertificate`). It was checked against what the server trusts as the connection was
    * secured.
    */
  def clientCertificate: Option[Array[Byte]] = certificate.map(_.clone())

/** A request as a server gives it to a handler: its head, and its body as it comes.
  *
  * It is what the body is of. The body can be read for as long as the request is being answered, and is the answer's to
  * be made of, as one that sends back what it was sent is. Neither it nor anything made of it can be kept: nothing that
  * outlives the request can hold what is of it, and a body that is read after its request fails.
  *
  * `scope` is the request's own: what is opened in it is closed once the request has been answered. `connection` is
  * what is known of the connection it came over. `length` is how long the request said its body is, where it said: what
  * it sent may be told from what it was to send by it, and a body refused for its length before any of it is read.
  */
final class Incoming(
    val head: HttpRequest[NoBody],
    source: ByteSource^,
    val connection: ConnectionInfo,
    val length: Option[Long] = None
)(using
    within: Scope^
):

  /** The body, to be read to its end or as much of it as is wanted, and what trailed it, once it has been. */
  def body: ReceivedBody^{this} = ReceivedBody(source, source)

  /** The scope the request is answered in, which ends when it has been. */
  def scope: Scope^{this} = within

  def method: String = head.method
  def scheme: String = head.scheme
  def authority: String = head.authority
  def target: String = head.target
  def headers: Seq[Header] = head.headers
  def header(name: String): Option[String] = head.header(name)

  /** The request with what `make` makes of its body: `make` is given the body itself, and may read it. What it makes is
    * of this request where it is made of the body, and of nothing where it is not, as text that was read is.
    * {{{
    * val request: HttpRequest[String] = incoming.read(body => String(Http1.all(body), "UTF-8"))
    * }}}
    */
  def read[A](make: ReceivedBody^{this} => A): HttpRequest[A] = head.copy(body = make(body))

  /** The request whole, its body still to be read. */
  def request: HttpRequest[ReceivedBody^{this}] = read(body => body)

/** What a server makes of a request. It runs as gears code does, and may suspend.
  * {{{
  * val handler = HttpHandler: incoming =>
  *   incoming.target match
  *     case "/echo" => HttpResponse(200, Nil, HttpBody.Source(incoming.body))
  *     case _       => HttpResponse(404)
  * }}}
  * Its answer may be made of the request, and is written before the request is over. A handler is made of `C`, as are
  * its responses where they are not of the request: one that uses nothing that is tracked is an `HttpHandler`.
  *
  * It is a trait, and not the function it is made from, so that it is asked with the `Async` of whoever asks it: a
  * function that takes its `Async` from where it is, kept as a value where there is one already, would be given that
  * one there and then, and run with it ever after.
  */
trait HttpHandlerOf[C^]:
  def apply(incoming: Incoming^)(using a: Async^): HttpResponse[HttpBody^{incoming, C}]

/** A handler made of nothing that is tracked. */
type HttpHandler = HttpHandlerOf[{}]

object HttpHandler:

  /** A handler from a function of the request. */
  def apply[C^](
      answer: (a: Async^) ?->{C} (incoming: Incoming^) ->{a, C} HttpResponse[HttpBody^{incoming, C}]
  ): HttpHandlerOf[C]^{C} = new HttpHandlerOf[C]:
    def apply(incoming: Incoming^)(using a: Async^): HttpResponse[HttpBody^{incoming, C}] = answer(incoming)

  /** A handler of requests whose bodies are made into an `A` before it is asked: a function of plain data. What `make`
    * makes cannot be of the body it is given.
    * {{{
    * HttpHandler.of(body => String(Http1.all(body), "UTF-8")): request =>
    *   HttpResponse(200, Nil, HttpBody.text(request.body.reverse))
    * }}}
    */
  def of[C^, A](make: (a: Async^) ?->{C} (body: ReceivedBody^) ->{a, C} A)(
      answer: (a: Async^) ?->{C} HttpRequest[A] ->{a, C} HttpResponse[HttpBody^{C}]
  ): HttpHandlerOf[C]^{C} = new HttpHandlerOf[C]:
    def apply(incoming: Incoming^)(using a: Async^): HttpResponse[HttpBody^{incoming, C}] =
      answer(incoming.read(body => make(body)))

/** The body of a request, as it is lent to a handler: read through to what it is of until the request has been
  * answered, and a failure to read after that.
  */
private[http] final class Lent(body: ByteSource^) extends ReceivedBody:
  @volatile private var over = false

  def readOrNull()(using Async^): Chunk[Byte] | Null =
    if over then throw new IllegalStateException("The body of a request that has been answered is not read")
    body.readOrNull()

  def trailers: Seq[Header] = ReceivedBody.trailers(body)

  def end(): Unit = over = true

private[http] object Lent:
  /** `body`, for as long as the scope: the scope of the one request. */
  def apply(body: ByteSource^)(using s: Scope^, a: Async^): ByteSource^{s} =
    Scope.bracket(new Lent(body))(_.end())

/** The body of a message that is to be written. */
enum HttpBody:
  case Empty

  /** These bytes. */
  case Bytes(bytes: Array[Byte])

  /** What is read from `source`, to its end: of `size` bytes, if that is known. */
  case Source(source: ByteSource^, size: Option[Long] = None)

  /** What `stream` emits, to its end: of `size` bytes, if that is known. */
  case Streamed(stream: Stream[Chunk[Byte]]^, size: Option[Long] = None)

  /** `body`, with `after` told how writing it went, once it is written or has failed. */
  case Listened(body: HttpBody^, after: Try[Unit] => Async^ ?=> Unit)

  /** `body`, and after it the headers that `trailers` gives once `body` has been written: what is known only then, as
    * how it went is, or a sum of it. They are sent where the message is one that can end with headers: over HTTP/2, and
    * over HTTP/1.1 in chunks, which a body with trailers is always sent in. Elsewhere (HTTP/1.0) they are dropped.
    */
  case Trailed(body: HttpBody^, trailers: () => Seq[Header])

  /** No body, but the connection itself, for another protocol to be spoken over it: the body of a response that agrees
    * to a request to change protocol (101). Once the head of the response is written, `run` is given the connection,
    * with whatever the client had sent after its request, and the connection is ended when it returns. Only HTTP/1.1
    * has such a response.
    */
  case Upgrade(run: (Connection^, Async^) => Unit)

  /** How many bytes it is of, where that is known before it is written. */
  def length: Option[Long] = this match
    case Empty             => Some(0L)
    case Bytes(bytes)      => Some(bytes.length.toLong)
    case Source(_, size)   => size
    case Streamed(_, size) => size
    case Listened(body, _) => body.length
    case Trailed(_, _)     => None // which is what has it sent in chunks
    case Upgrade(_)        => None

  /** The bytes it is, where they are at hand before it is written: `null` where it is made as it is written. */
  private[http] def atHand: Chunk[Byte] | Null = this match
    case Empty             => Chunk.empty
    case Bytes(bytes)      => gears.async.streams.ByteChunk.wrap(bytes)
    case Listened(body, _) => body.atHand
    case Trailed(body, _)  => body.atHand
    case _                 => null

  /** Tells those that listen for it how the writing went. */
  private[http] def written(result: Try[Unit])(using Async^): Unit = this match
    case Listened(body, after) =>
      body.written(result)
      after(result)
    case Trailed(body, _) => body.written(result)
    case _                => ()

  /** Writes it to `sink`, and ends that. */
  private[http] def writeTo(sink: Http1.Framed^)(using Async^): Unit =
    def write(body: HttpBody^): Unit = body match
      case Empty             => ()
      case Bytes(bytes)      => sink.write(gears.async.streams.ByteChunk.wrap(bytes))
      case Source(source, _) =>
        var bytes = source.readOrNull()
        while bytes != null do
          sink.write(bytes)
          bytes = source.readOrNull()
      // Of no length that is known, as what is made as things happen is, a little at a time: it is made ahead of its
      // writing, and what is made while one write is under way goes out together in the next. What says its length
      // is written as it is made, a piece to a write, which is quicker for pieces that are large.
      case Streamed(stream, None) =>
        stream.conflate(HttpBody.AtOnce, _.size)(_ ++ _).evalSink(sink.write).foreachDrop
      case Streamed(stream, _) => stream.evalSink(sink.write).foreachDrop
      case Listened(body, _)   => write(body)
      case Trailed(body, _)    => write(body)
      case Upgrade(_)          => throw new IllegalStateException("A change of protocol is not a body to be written")
    // What trails it, asked for once it has been written.
    def trailing(body: HttpBody^): Seq[Header] = body match
      case Trailed(body, trailers) => trailing(body) ++ trailers()
      case Listened(body, _)       => trailing(body)
      case _                       => Nil
    try
      // What is at hand is written with its end, as one: and with the head before it, where that was held for it.
      val whole = atHand
      if whole != null then sink.endWith(whole, trailing(this))
      else
        write(this)
        sink.end(trailing(this))
    catch
      case e: Throwable =>
        written(scala.util.Failure(e))
        throw e
    written(scala.util.Success(()))

object HttpBody:
  /** How much of a body that is made as it is written may wait to be written at once. */
  private[http] inline val AtOnce = 64 * 1024

  /** A body that is `text`, as UTF-8. */
  def text(text: String): HttpBody = Bytes(text.getBytes("UTF-8"))
