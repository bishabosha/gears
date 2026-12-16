package gears.async.http

import gears.async.Async
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.Connection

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

/** What a request has for a body where it is its head alone: no body is there to be read from it. */
sealed trait NoBody

case object NoBody extends NoBody

/** A request as a server gives it to a handler: its head, and its body as it comes.
  *
  * It is what the body is of. The body can be read for as long as the request is being answered, and is the answer's to
  * be made of, as one that sends back what it was sent is. Neither it nor anything made of it can be kept: nothing that
  * outlives the request can hold what is of it, and a body that is read after its request fails.
  *
  * `scope` is the request's own: what is opened in it is closed once the request has been answered.
  */
final class Incoming(val head: HttpRequest[NoBody], source: ByteSource^)(using within: Scope^):

  /** The body, to be read to its end or as much of it as is wanted. */
  def body: ByteSource^{this} = source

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
  def read[A](make: ByteSource^{this} => A): HttpRequest[A] = head.copy(body = make(body))

  /** The request whole, its body still to be read. */
  def request: HttpRequest[ByteSource^{this}] = read(body => body)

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
  def of[C^, A](make: (a: Async^) ?->{C} (body: ByteSource^) ->{a, C} A)(
      answer: (a: Async^) ?->{C} HttpRequest[A] ->{a, C} HttpResponse[HttpBody^{C}]
  ): HttpHandlerOf[C]^{C} = new HttpHandlerOf[C]:
    def apply(incoming: Incoming^)(using a: Async^): HttpResponse[HttpBody^{incoming, C}] =
      answer(incoming.read(body => make(body)))

/** The body of a request, as it is lent to a handler: read through to what it is of until the request has been
  * answered, and a failure to read after that.
  */
private[http] final class Lent(body: ByteSource^) extends ByteSource:
  @volatile private var over = false

  def readOrNull()(using Async^): Chunk[Byte] | Null =
    if over then throw new IllegalStateException("The body of a request that has been answered is not read")
    body.readOrNull()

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
    case Upgrade(_)        => None

  /** Tells those that listen for it how the writing went. */
  private[http] def written(result: Try[Unit])(using Async^): Unit = this match
    case Listened(body, after) =>
      body.written(result)
      after(result)
    case _ => ()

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
      case Streamed(stream, _) => stream.evalSink(sink.write).foreachDrop
      case Listened(body, _)   => write(body)
      case Upgrade(_)          => throw new IllegalStateException("A change of protocol is not a body to be written")
    try
      write(this)
      sink.end()
    catch
      case e: Throwable =>
        written(scala.util.Failure(e))
        throw e
    written(scala.util.Success(()))

object HttpBody:
  /** A body that is `text`, as UTF-8. */
  def text(text: String): HttpBody = Bytes(text.getBytes("UTF-8"))
