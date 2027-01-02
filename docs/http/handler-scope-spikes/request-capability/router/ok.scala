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

// A route: a handler that may not answer.
type Route[C^] = (a: Async^) ?->{C} (incoming: Incoming^) ->{a, C} Option[HttpResponse[HttpBody^{incoming, C}]]

object Route:
  private def at[C^](method: String, path: String)(handler: Handler[C]): Route[C] =
    (incoming: Incoming^) =>
      if incoming.head.method == method && incoming.head.target == path then Some(handler(incoming)) else None

  /** A route with no body to read: a function of the request's head. */
  def get[C^](path: String)(
      answer: (a: Async^) ?->{C} HttpRequest[Unit] ->{a, C} HttpResponse[HttpBody^{C}]
  ): Route[C] = at("GET", path)((incoming: Incoming^) => answer(incoming.head))

  /** A route whose body is made into an `A` before it is asked: a function of plain data. */
  def post[C^, A](path: String)(make: (a: Async^) ?->{C} (body: ByteSource^) ->{a, C} A)(
      answer: (a: Async^) ?->{C} HttpRequest[A] ->{a, C} HttpResponse[HttpBody^{C}]
  ): Route[C] = at("POST", path)(Handler.of(make)(answer))

  /** A route given the request as it comes: its answer may be made of the body. */
  def streamed[C^](path: String)(handler: Handler[C]): Route[C] = at("POST", path)(handler)

def routes[C^](all: Route[C]*): Handler[C] = (incoming: Incoming^) =>
  def from(rest: Seq[Route[C]]): HttpResponse[HttpBody^{incoming, C}] =
    if rest.isEmpty then HttpResponse(404, Nil, HttpBody.Empty)
    else
      val route: Route[C] = rest.head
      route(incoming).getOrElse(from(rest.tail))
  from(all)

final case class User(name: String)

def app[C^]: Handler[C] = routes(
  Route.get("/hello")(request => HttpResponse(200, Nil, HttpBody.text("hello " + request.target))),
  Route.post("/users")(body => User(text(body))): request =>
    HttpResponse(if request.body.name.isEmpty then 400 else 201, Nil, HttpBody.Empty),
  Route.streamed("/echo")(incoming => HttpResponse(200, Nil, HttpBody.Source(incoming.body))),
  Route.streamed("/upload"): incoming =>
    var count = 0
    var chunk = incoming.body.readOrNull()
    while chunk != null do { count += chunk.size; chunk = incoming.body.readOrNull() }
    HttpResponse(if count > 0 then 200 else 204, Nil, HttpBody.Empty)
)

// routes made of something of the application's
trait Database:
  def find(name: String)(using Async^): Option[User]

def withDatabase(database: Database^): Handler[{database}] = routes(
  Route.get("/first")(request => HttpResponse(if database.find("first").isEmpty then 404 else 200, Nil, HttpBody.Empty)),
  Route.streamed("/echo")(incoming => HttpResponse(200, Nil, HttpBody.Source(incoming.body)))
)

def run(connection: Conn^)(using Async^): Unit = serve(connection, app)
