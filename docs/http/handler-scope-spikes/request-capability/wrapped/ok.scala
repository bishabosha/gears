//> using scala 3.10.1
import language.experimental.captureChecking
import gears.async.*
import gears.async.streams.{ByteSource, Chunk, Scope}
import gears.async.http.{HttpRequest, HttpResponse, HttpBody}

// What a server gives: the request as it comes. It is the capability, and its body is of it.
final class Incoming(val head: HttpRequest[Unit], source: ByteSource^):
  def body: ByteSource^{this} = source

  /** The request whole, its body to be read as it comes: the body is still of this. */
  def request: HttpRequest[ByteSource^{this}] = head.copy(body = body)

  /** The request with its body read to its end and made into an `A`: plain data, of nothing. */
  def read[A](make: Array[Byte] -> A)(using Async^): HttpRequest[A] =
    val out = java.io.ByteArrayOutputStream()
    var chunk = source.readOrNull()
    while chunk != null do { out.write(chunk.toArray); chunk = source.readOrNull() }
    head.copy(body = make(out.toByteArray))

type Handler[C^] = (a: Async^) ?->{C} (incoming: Incoming^) ->{a, C} HttpResponse[HttpBody^{incoming, C}]

object Handler:
  /** A handler of requests whose bodies are read before it is asked: a function of plain data. */
  def of[C^, A](make: Array[Byte] -> A)(answer: (a: Async^) ?->{C} HttpRequest[A] ->{a, C} HttpResponse[HttpBody^{C}]): Handler[C] =
    (incoming: Incoming^) => answer(incoming.read(make))

trait Conn:
  def head()(using Async^): HttpRequest[Unit]
  def body()(using s: Scope^): ByteSource^{s, this}
  def write(response: HttpResponse[HttpBody^])(using Async^): Unit

// The server: each request in a scope of its own, closed before the next. Nothing is cast.
def serveOne[C^](handler: Handler[C], connection: Conn^{C})(using Async^): Unit =
  Scope: s ?=>
    val incoming = Incoming(connection.head(), connection.body())
    connection.write(handler(incoming))

def serve(connection: Conn^, handler: Handler[{connection}])(using Async^): Unit =
  serveOne(handler, connection)
  serveOne(handler, connection)

// the nice wrapper, body read: plain lambdas of plain data
def hello[C^]: Handler[C] = Handler.of[C, String](String(_, "UTF-8")): request =>
  HttpResponse(200, Nil, HttpBody.text(request.method + " " + request.body))
// plain data may be kept
def remembering: Handler[{}] =
  var last: Option[HttpRequest[String]] = None
  Handler.of[{}, String](String(_, "UTF-8")): request =>
    val before = last
    last = Some(request)
    HttpResponse(200, Nil, HttpBody.text(before.fold("")(_.body)))
// the nice wrapper, body as it comes: echo
def echo[C^]: Handler[C] = incoming =>
  val request = incoming.request
  HttpResponse(200, request.headers, HttpBody.Source(request.body))
def echoStreamed[C^]: Handler[C] = incoming => HttpResponse(200, Nil, HttpBody.Streamed(incoming.request.body.reads))
// a wrapper passing on something made of the first
final class Decoded(source: ByteSource^) extends ByteSource:
  def readOrNull()(using Async^): Chunk[Byte] | Null = source.readOrNull()
def decoding[C^](inner: Handler[C]): Handler[C] = (incoming: Incoming^) =>
  inner(Incoming(incoming.head, Decoded(incoming.body)))
def app[C^]: Handler[C] = decoding[C](echo[C])
