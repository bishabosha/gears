//> using scala 3.10.1
import language.experimental.captureChecking
import gears.async.*
import gears.async.streams.{ByteSource, Chunk, Scope}

final case class Req[+B](method: String, body: B)
final case class Res[+B](status: Int, body: B)

trait Conn:
  def body()(using s: Scope^): ByteSource^{s, this}

trait HandlerOf[C^]:
  def apply(using s: Scope^, a: Async^)(request: Req[ByteSource^{s, C}]): Res[Option[ByteSource^{s, C}]]

def serveOne[C^](handler: HandlerOf[C]^{C}, connection: Conn^{C})(using Async^): Int =
  Scope: s ?=>
    val body = connection.body()
    handler(Req("GET", body)).status

def serve[C^](handler: HandlerOf[C]^{C}, connection: Conn^{C})(using Async^): Int =
  serveOne(handler, connection) + serveOne(handler, connection)

def good[C^]: HandlerOf[C]^{C} = new HandlerOf[C]:
  def apply(using s: Scope^, a: Async^)(request: Req[ByteSource^{s, C}]): Res[Option[ByteSource^{s, C}]] =
    val chunk = request.body.readOrNull()
    Res(if chunk == null then 204 else 200, None)

def echo[C^]: HandlerOf[C]^{C} = new HandlerOf[C]:
  def apply(using s: Scope^, a: Async^)(request: Req[ByteSource^{s, C}]): Res[Option[ByteSource^{s, C}]] =
    Res(200, Some(request.body))

def run(connection: Conn^)(using Async^): Int = serve[{connection}](good[{connection}], connection)
