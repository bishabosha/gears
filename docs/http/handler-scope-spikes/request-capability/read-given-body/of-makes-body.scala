//> using scala 3.10.1
import language.experimental.captureChecking
import gears.async.*
import gears.async.streams.{ByteSource, Chunk, Scope}
import gears.async.http.{HttpRequest, HttpResponse, HttpBody}

// What a server gives: the request as it comes. It is the capability, and its body is of it.
final class Incoming(val head: HttpRequest[Unit], source: ByteSource^):
  def body: ByteSource^{this} = source

  /** The request with what `make` makes of its body: `make` is given the body itself, and may read it. */
  def read[A](make: ByteSource^{this} => A): HttpRequest[A] = head.copy(body = make(body))

  /** The request whole, its body to be read as it comes: the body is still of this. */
  def request: HttpRequest[ByteSource^{this}] = read(body => body)

type Handler[C^] = (a: Async^) ?->{C} (incoming: Incoming^) ->{a, C} HttpResponse[HttpBody^{incoming, C}]

object Handler:
  /** A handler of requests whose bodies are made into an `A` before it is asked: a function of plain data. */
  def of[C^, A](make: (a: Async^) ?->{C} (body: ByteSource^) ->{a, C} A)(
      answer: (a: Async^) ?->{C} HttpRequest[A] ->{a, C} HttpResponse[HttpBody^{C}]
  ): Handler[C] =
    (incoming: Incoming^) => answer(incoming.read(body => make(body)))

/** A body read to its end, as text. */
def text(body: ByteSource^)(using Async^): String =
  val out = java.io.ByteArrayOutputStream()
  var chunk = body.readOrNull()
  while chunk != null do { out.write(chunk.toArray); chunk = body.readOrNull() }
  out.toString("UTF-8")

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

// the body itself as the "plain data": then the function of plain data could keep it
def app[C^]: Handler[C] =
  var kept: Option[ByteSource^{C}] = None
  Handler.of[C, ByteSource^{C}](body => body): request =>
    kept = Some(request.body)
    HttpResponse(200, Nil, HttpBody.Empty)
