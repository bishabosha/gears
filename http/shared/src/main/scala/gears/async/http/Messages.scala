package gears.async.http

import gears.async.Async
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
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

/** What a server makes of a request. It runs as gears code does, and may suspend.
  *
  * To code that is capture checked this is a handler made of nothing that is tracked, as are its responses: one that
  * uses what the application has, or answers with it, as a body that is a stream of the application's, is an
  * `HttpHandlerOf` what it uses. The request's body is lent on trust: it is the server's for as long as the response is
  * being written, and nothing holds a handler to that, which the type of a function has no way to say here.
  */
type HttpHandler = HttpHandlerOf[{}]

/** A handler that is made of `C`, as are the bodies of its responses: what a server's handler is to code that is
  * capture checked.
  */
type HttpHandlerOf[C^] = HttpRequest[ByteSource] ->{C} Async^ ?->{C} HttpResponse[HttpBody^{C}]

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
