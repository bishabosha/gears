//> using scala 3.10.1
// The control: a client and a server, used as they may be. This one compiles.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.CancelSignal
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def ask(using Io[IpStreams & Resolving], StreamApp.IoSupport, Async^): Int =
  Scope:
    val client = HttpClient()
    val request = HttpRequest("GET", "http", "localhost", "/", Nil, HttpBody.Empty)
    // A response read within the scope it was asked for in.
    val length = Scope(Http1.all(client.send(request).body).length)
    // Events, as they come, for as long as their scope.
    val events = Scope(ServerSentEvents.events(client.send(request)).take(3).runToList)
    // A web socket, for as long as its scope.
    Scope:
      val socket = WebSocket.connect(client, "ws://localhost:8080/echo")
      socket.sendText("hello")
      socket.receive()
    length + events.size

// A handler whose responses are made of what the application has: a stream of its own.
// It answers with the body it was sent, too: the body is of the request, and so may the answer be.
def handler(ticks: Stream[Chunk[Byte]]^): HttpHandlerOf[{ticks}]^{ticks} = HttpHandler: incoming =>
  incoming.target match
    case "/ticks" => HttpResponse(200, Nil, HttpBody.Streamed(ticks))
    case "/echo"  => HttpResponse(200, Nil, HttpBody.Streamed(incoming.body.reads))
    case "/all"   => HttpResponse(200, Nil, HttpBody.Bytes(Http1.all(incoming.body)))
    case "/ws"    => WebSocket.accept(incoming.head)(socket => socket.messages.sink(socket.send).foreachDrop)
    case _        => HttpResponse(404)

// The request whole, and what is made of its body by reading it.
def whole: HttpHandler = HttpHandler: incoming =>
  val request = incoming.request
  HttpResponse(200, request.headers, HttpBody.Source(request.body))

def sized: HttpHandler = HttpHandler: incoming =>
  val request: HttpRequest[Int] = incoming.read(body => Http1.all(body).length)
  HttpResponse(200, Nil, HttpBody.text(request.body.toString))

// A handler of plain data, which may be kept.
def remembering: HttpHandler =
  var last: Option[HttpRequest[String]] = None
  HttpHandler.of(body => String(Http1.all(body), "UTF-8")): request =>
    val before = last
    last = Some(request)
    HttpResponse(200, Nil, HttpBody.text(before.fold("")(_.body)))

// A handler over another, which passes on a request of its own making.
def passing[C^](inner: HttpHandlerOf[C]^{C}): HttpHandlerOf[C]^{C} = HttpHandler[C]: (incoming: Incoming^) =>
  val scope: Scope^{incoming} = incoming.scope
  inner(Incoming(incoming.head.copy(target = "/echo"), incoming.body, incoming.connection)(using scope))

def serve(listener: StreamServer^, ticks: Stream[Chunk[Byte]]^, shutdown: CancelSignal)(using Io[Interface], Async^): Unit =
  HttpServer.serve(listener, ContentEncoding.handler(handler(ticks)), shutdown = shutdown)
