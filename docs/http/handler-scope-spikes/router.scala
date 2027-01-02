//> using scala 3.10.1
import language.experimental.captureChecking
import gears.async.*
import gears.async.streams.{ByteSource, Chunk, Scope}

final case class Req[+B](method: String, path: String, body: B)
final case class Res[+B](status: Int, body: B)
type Out[C^] = Res[Option[ByteSource^{C}]]

trait HandlerOf[C^]:
  def apply(using s: Scope^, a: Async^)(request: Req[ByteSource^{s, C}]): Out[{s, C}]

def all(body: ByteSource^)(using Async^): String =
  val out = new StringBuilder
  var chunk = body.readOrNull()
  while chunk != null do { out.append(new String(chunk.toArray)); chunk = body.readOrNull() }
  out.toString

// ---- The framework: a route is a handler that may decline.
trait Route[C^]:
  def attempt(using s: Scope^, a: Async^)(request: Req[ByteSource^{s, C}]): Option[Out[{s, C}]]

object Route:
  /** A route with no use for the body: what it is given is a plain function of the path. */
  def get[C^](path: String)(answer: String ->{C} Async^ ?->{C} Out[C]): Route[C]^{C} = new Route[C]:
    def attempt(using s: Scope^, a: Async^)(request: Req[ByteSource^{s, C}]): Option[Out[{s, C}]] =
      if request.method == "GET" && request.path == path then Some(answer(request.path)) else None

  /** A route of a body that is read whole and decoded before the function sees it: the function is of plain data. */
  def post[C^, A](path: String, decode: String -> A)(answer: A ->{C} Async^ ?->{C} Out[C]): Route[C]^{C} =
    new Route[C]:
      def attempt(using s: Scope^, a: Async^)(request: Req[ByteSource^{s, C}]): Option[Out[{s, C}]] =
        if request.method == "POST" && request.path == path then Some(answer(decode(all(request.body)))) else None

  /** A route that reads its body as it comes: the body is the function's own parameter, for the one call. */
  def streamed[C^](path: String)(answer: (a: Async^) ?->{C} ByteSource^ ->{a, C} Out[C]): Route[C]^{C} =
    new Route[C]:
      def attempt(using s: Scope^, a: Async^)(request: Req[ByteSource^{s, C}]): Option[Out[{s, C}]] =
        if request.path == path then Some(answer(request.body)) else None

/** The routes as one handler: the first that takes the request, or 404. */
def routes[C^](first: Route[C]^{C}, second: Route[C]^{C}, third: Route[C]^{C}): HandlerOf[C]^{C} = new HandlerOf[C]:
  def apply(using s: Scope^, a: Async^)(request: Req[ByteSource^{s, C}]): Out[{s, C}] =
    first.attempt(request).orElse(second.attempt(request)).orElse(third.attempt(request)).getOrElse(Res(404, None))

// ---- An application
final case class User(name: String)

def app[C^]: HandlerOf[C]^{C} = routes[C](
  Route.get("/hello")(path => Res(200, None)),
  Route.post("/users", User(_))(user => Res(if user.name.isEmpty then 400 else 201, None)),
  Route.streamed("/upload"): body =>
    var count = 0
    var chunk = body.readOrNull()
    while chunk != null do { count += chunk.size; chunk = body.readOrNull() }
    Res(if count > 0 then 200 else 204, None)
)
