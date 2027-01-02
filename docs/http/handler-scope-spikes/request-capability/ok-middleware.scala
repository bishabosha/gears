//> using scala 3.10.1
import language.experimental.captureChecking
import gears.async.*
import gears.async.streams.{ByteSource, Chunk, Scope}

// The request is the capability: its body is of the request itself.
final class Req(val method: String, val path: String, source: ByteSource^):
  def body: ByteSource^{this} = source

final case class Res[+B](status: Int, body: B)
type Out[C^] = Res[Option[ByteSource^{C}]]

trait Conn:
  def body()(using s: Scope^): ByteSource^{s, this}
  def write(response: Res[Option[ByteSource^]])(using Async^): Unit

type Handler[C^] = (a: Async^) ?->{C} (request: Req^) ->{a, C} Out[{request, C}]

// The server: each request in a scope of its own, closed before the next. Nothing is cast.
def serveOne[C^](handler: Handler[C], connection: Conn^{C}, path: String)(using Async^): Unit =
  Scope: s ?=>
    val request = Req("POST", path, connection.body())
    connection.write(handler(request))

def serve(connection: Conn^, handler: Handler[{connection}])(using Async^): Unit =
  serveOne(handler, connection, "/echo")
  serveOne(handler, connection, "/count")


// A wrapper that passes on a request of its own making, whose body is made of the first one's.
final class Decoded(source: ByteSource^) extends ByteSource:
  def readOrNull()(using Async^): Chunk[Byte] | Null = source.readOrNull()
def decoding[C^](inner: Handler[C]): Handler[C] = (request: Req^) =>
  val passed = Req(request.method, request.path, Decoded(request.body))
  inner(passed)
def app[C^]: Handler[C] = decoding[C](request => Res(200, Some(request.body)))
