//> using scala 3.10.1
import language.experimental.captureChecking
import gears.async.*
import gears.async.streams.{ByteSource, Chunk, Scope}

final case class Req[+B](method: String, path: String, body: B)
final case class Res[+B](status: Int, body: B)
type Out[C^] = Res[Option[ByteSource^{C}]]

// A connection that is used again: the body of each request is of the connection, and of the scope it was asked in.
trait Conn:
  def body()(using s: Scope^): ByteSource^{s, this}
  def write(response: Res[Option[ByteSource^]])(using Async^): Unit

trait HandlerOf[C^]:
  def apply(using s: Scope^, a: Async^)(request: Req[ByteSource^{s, C}]): Out[{s, C}]

trait Route[C^]:
  def attempt(using s: Scope^, a: Async^)(request: Req[ByteSource^{s, C}]): Option[Out[{s, C}]]

object Route:
  def get[C^](path: String)(answer: String ->{C} Async^ ?->{C} Out[C]): Route[C]^{C} = new Route[C]:
    def attempt(using s: Scope^, a: Async^)(request: Req[ByteSource^{s, C}]): Option[Out[{s, C}]] =
      if request.method == "GET" && request.path == path then Some(answer(request.path)) else None

  /** A route that has the body at hand as it comes (`Route.body`), and may answer with it. */
  def streamed[C^](path: String)(answer: (a: Async^, body: ByteSource^) ?->{C} Out[{body, C}]): Route[C]^{C} =
    new Route[C]:
      def attempt(using s: Scope^, a: Async^)(request: Req[ByteSource^{s, C}]): Option[Out[{s, C}]] =
        if request.path == path then Some(answer(using a, request.body)) else None

  /** The body of the request that a streamed route is answering. */
  def body(using it: ByteSource^): ByteSource^{it} = it

def routes[C^](first: Route[C]^{C}, second: Route[C]^{C}, third: Route[C]^{C}): HandlerOf[C]^{C} = new HandlerOf[C]:
  def apply(using s: Scope^, a: Async^)(request: Req[ByteSource^{s, C}]): Out[{s, C}] =
    first.attempt(request).orElse(second.attempt(request)).orElse(third.attempt(request)).getOrElse(Res(404, None))

// The server: each request in a scope of its own, closed before the next. Nothing is cast.
def serveOne[C^](handler: HandlerOf[C]^{C}, connection: Conn^{C}, path: String)(using Async^): Unit =
  Scope: s ?=>
    val body = connection.body()
    connection.write(handler(Req("POST", path, body)))

def serve(connection: Conn^, handler: HandlerOf[{connection}]^{connection})(using Async^): Unit =
  serveOne(handler, connection, "/echo")
  serveOne(handler, connection, "/count")


def app[C^]: HandlerOf[C]^{C} = routes[C](
  Route.get("/hello")(path => Res(200, None)),
  Route.streamed("/echo")(Res(200, Some(Route.body))),
  Route.streamed("/count"):
    var count = 0
    var chunk = Route.body.readOrNull()
    while chunk != null do { count += chunk.size; chunk = Route.body.readOrNull() }
    Res(count, None)
)

def run(connection: Conn^)(using Async^): Unit = serve(connection, app[{connection}])
