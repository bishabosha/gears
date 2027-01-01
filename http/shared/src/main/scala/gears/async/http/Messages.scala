package gears.async.http

import gears.async.Async
import gears.async.io.IpSocketAddress
import gears.async.io.UnixAddress
import gears.async.streams
import gears.async.streams.ByteSource
import gears.async.streams.Bytes
import gears.async.streams.Pipe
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

  /** `body`, of `most` bytes at the most: a read that takes it past that fails, with an `HttpException` that says the
    * body is too long (413). What trailed `body` trails it. It is `HttpBody.limit`, of a body that is read and not run:
    * both count with the one `HttpBody.Limit`.
    */
  def limited(body: ByteSource^, most: Long): Limited^{body} = new Limited(body, most)

  final class Limited private[ReceivedBody] (body: ByteSource^, most: Long) extends ReceivedBody:
    private val limit = new HttpBody.Limit(most)

    /** Whether more was read than there may be. */
    def exceeded: Boolean = limit.exceeded

    def readOrNull()(using Async^): Bytes | Null =
      val chunk = body.readOrNull()
      if chunk == null then null else limit(chunk)

    def trailers: Seq[Header] = ReceivedBody.trailers(body)

  /** What is read from `source`, with what trailed `from`: for a body that is `from` read some other way. */
  def apply(source: ByteSource^, from: ByteSource^): ReceivedBody^{source, from} = new ReceivedBody:
    def readOrNull()(using Async^): Bytes | Null = source.readOrNull()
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
  def scope: Scope^{this.only[caps.SharedCapability]} = within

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
  // Under this object's lock.
  private var over = false
  private var underWay = 0

  def readOrNull()(using Async^): Bytes | Null =
    synchronized {
      if over then throw new IllegalStateException("The body of a request that has been answered is not read")
      underWay += 1
    }
    try body.readOrNull()
    finally synchronized(underWay -= 1)

  def trailers: Seq[Header] = ReceivedBody.trailers(body)

  /** No read of it begins after this: whether none is under way either. */
  def end(): Boolean = synchronized {
    over = true
    underWay == 0
  }

private[http] object Lent:
  /** `body`, for as long as the scope: the scope of the one request. */
  def apply(body: ByteSource^)(using s: Scope^, a: Async^): Lent^{s, body} =
    Scope.bracket[{body}](new Lent(body))(_.end(): Unit)

/** The body of a message that is to be written: bytes, as a stream of them (`chunks`), and what is known of them before
  * they are written. Each kind of body says what it is itself, so that what one is made of stays what it is of.
  */
sealed trait HttpBody:
  /** How many bytes it is of, where that is known before it is written. */
  def length: Option[Long]

  /** The bytes it is, as they are written. */
  def chunks: Stream[Bytes]^{this}

  /** It with its bytes through `pipe`, told and trailed as it was. Bytes that are at hand are put through at once, and
    * are at hand still; what is made as it is written is put through as it is made, and is of no length that is known.
    */
  def through[C^](pipe: Pipe[Bytes, Bytes, C])(using Async^): HttpBody^{this, C}

  /** The bytes it is, where they are at hand before it is written: `null` where it is made as it is written. */
  private[http] def atHand: Bytes | Null = null

  /** Whether it is made as it is written, and so may yet read the request it answers. */
  private[http] def made: Boolean = false

  /** Tells those that listen for it how the writing went. */
  private[http] def written(result: Try[Unit])(using Async^): Unit = ()

  /** What trails it, asked for once it has been written. */
  private[http] def trailing: Seq[Header] = Nil

  /** Writes it to `sink`, and ends that. */
  private[http] final def writeTo(sink: Http1.Framed^)(using Async^): Unit =
    try
      // What is at hand is written with its end, as one: and with the head before it, where that was held for it.
      val whole = atHand
      if whole != null then sink.endWith(whole, trailing)
      else
        // What is made as it is written is made ahead of its writing: what is made while one write is under way goes
        // out together in the next, so that events a little at a time, and pieces smaller than the connection takes
        // at once, are not a write each.
        sink.writes(chunks.conflate(HttpBody.AtOnce, _.size)(_ ++ _)).foreachDrop
        sink.end(trailing)
    catch
      case e: Exception =>
        written(scala.util.Failure(e))
        throw e
    written(scala.util.Success(()))

object HttpBody:
  /** How much of a body that is made as it is written may wait to be written at once. */
  private[http] inline val AtOnce = 64 * 1024

  /** The count of a body that may be of `most` bytes: given each chunk as it comes, which it gives back, and failing at
    * the one that takes the body past that, with an `HttpException` that says so (413).
    */
  private[http] final class Limit(most: Long):
    private var read = 0L
    @volatile var exceeded = false

    def apply(chunk: streams.Bytes): streams.Bytes =
      read += chunk.size
      if read > most then
        exceeded = true
        throw new HttpException(s"A body of more than $most bytes", 413)
      chunk

  /** The stage that lets `most` bytes by, and fails at the chunk that takes what passed it beyond that, with an
    * `HttpException` that says the body is too long (413): for a body that is not to be more than so much, a request's
    * as it is read (`body.reads.through(HttpBody.limit(most))`), or one made as it is written
    * (`body.through(HttpBody.limit(most))`). Each run of it counts anew. What a server reads of a request is so limited
    * (`HttpServer.Settings.maxBody`).
    */
  def limit(most: Long): Pipe[streams.Bytes, streams.Bytes, {}] = upstream =>
    Stream.withEmitter[streams.Bytes] { emit =>
      val count = new Limit(most)
      upstream.foreach(chunk => emit(count(chunk)))
    }

  // What `pipe` makes of bytes that are at hand, at hand.
  private def at[C^](bytes: streams.Bytes, pipe: Pipe[streams.Bytes, streams.Bytes, C])(using Async^): HttpBody =
    var whole = streams.Bytes.empty
    pipe(Stream(bytes)).foreach(made => whole = whole ++ made)
    Bytes(whole.toArray)

  case object Empty extends HttpBody:
    def length: Option[Long] = Some(0L)
    def chunks: Stream[streams.Bytes] = Stream()
    def through[C^](pipe: Pipe[streams.Bytes, streams.Bytes, C])(using Async^): HttpBody^{C} =
      at(streams.Bytes.empty, pipe)
    override private[http] def atHand: streams.Bytes | Null = streams.Bytes.empty

  /** These bytes. */
  final case class Bytes(bytes: Array[Byte]) extends HttpBody:
    def length: Option[Long] = Some(bytes.length.toLong)
    def chunks: Stream[streams.Bytes] = Stream(streams.Bytes.wrap(bytes))
    def through[C^](pipe: Pipe[streams.Bytes, streams.Bytes, C])(using Async^): HttpBody^{C} =
      at(streams.Bytes.wrap(bytes), pipe)
    override private[http] def atHand: streams.Bytes | Null = streams.Bytes.wrap(bytes)

  /** What is read from `source`, to its end: of `size` bytes, if that is known. */
  final case class Source(source: ByteSource^, size: Option[Long] = None) extends HttpBody:
    def length: Option[Long] = size
    def chunks: Stream[streams.Bytes]^{this} = source.reads
    def through[C^](pipe: Pipe[streams.Bytes, streams.Bytes, C])(using Async^): HttpBody^{this, C} =
      Streamed(pipe(chunks))
    override private[http] def made: Boolean = true

  /** What `stream` emits, to its end: of `size` bytes, if that is known. */
  final case class Streamed(stream: Stream[streams.Bytes]^, size: Option[Long] = None) extends HttpBody:
    def length: Option[Long] = size
    def chunks: Stream[streams.Bytes]^{this} = stream
    def through[C^](pipe: Pipe[streams.Bytes, streams.Bytes, C])(using Async^): HttpBody^{this, C} =
      Streamed(pipe(stream))
    override private[http] def made: Boolean = true

  /** `body`, with `after` told how writing it went, once it is written or has failed. */
  final case class Listened(body: HttpBody^, after: Try[Unit] => Async^ ?=> Unit) extends HttpBody:
    def length: Option[Long] = body.length
    def chunks: Stream[streams.Bytes]^{this} = body.chunks
    def through[C^](pipe: Pipe[streams.Bytes, streams.Bytes, C])(using Async^): HttpBody^{this, C} =
      Listened(body.through(pipe), after)
    override private[http] def atHand: streams.Bytes | Null = body.atHand
    override private[http] def made: Boolean = body.made
    override private[http] def written(result: Try[Unit])(using Async^): Unit =
      body.written(result)
      after(result)
    override private[http] def trailing: Seq[Header] = body.trailing

  /** `body`, and after it the headers that `trailers` gives once `body` has been written: what is known only then, as
    * how it went is, or a sum of it. They are sent where the message is one that can end with headers: over HTTP/2, and
    * over HTTP/1.1 in chunks, which a body with trailers is always sent in. Elsewhere (HTTP/1.0) they are dropped.
    */
  final case class Trailed(body: HttpBody^, trailers: () => Seq[Header]) extends HttpBody:
    def length: Option[Long] = None // which is what has it sent in chunks
    def chunks: Stream[streams.Bytes]^{this} = body.chunks
    def through[C^](pipe: Pipe[streams.Bytes, streams.Bytes, C])(using Async^): HttpBody^{this, C} =
      Trailed(body.through(pipe), trailers)
    override private[http] def atHand: streams.Bytes | Null = body.atHand
    override private[http] def made: Boolean = body.made
    override private[http] def written(result: Try[Unit])(using Async^): Unit = body.written(result)
    override private[http] def trailing: Seq[Header] = body.trailing ++ trailers()

  /** No body, but the connection itself, for another protocol to be spoken over it: the body of a response that agrees
    * to a request to change protocol (101). Once the head of the response is written, `run` is given the connection,
    * with whatever the client had sent after its request, and the connection is ended when it returns. Only HTTP/1.1
    * has such a response.
    */
  final case class Upgrade(run: (Connection^, Async^) => Unit) extends HttpBody:
    def length: Option[Long] = None
    def chunks: Stream[streams.Bytes]^{this} = Stream.eval[streams.Bytes]:
      throw new IllegalStateException("A change of protocol is not a body to be written")
    def through[C^](pipe: Pipe[streams.Bytes, streams.Bytes, C])(using Async^): HttpBody^{this, C} = this

  /** A body that is `text`, as UTF-8. */
  def text(text: String): HttpBody = Bytes(text.getBytes("UTF-8"))
