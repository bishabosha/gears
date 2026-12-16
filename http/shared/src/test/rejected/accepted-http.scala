//> using scala 3.10.1
// The control: a client and a server, used as they may be. This one compiles.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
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
def handler(ticks: Stream[Chunk[Byte]]^): HttpHandlerOf[{ticks}]^{ticks} =
  HttpHandler[{ticks}]: (request: HttpRequest[Unit], body: ByteSource^) =>
    request.target match
      case "/ticks" => HttpResponse(200, Nil, HttpBody.Streamed(ticks))
      case "/echo"  => HttpResponse(200, Nil, HttpBody.Streamed(body.reads))
      case "/all"   => HttpResponse(200, Nil, HttpBody.Bytes(Http1.all(body)))
      case "/ws"    => WebSocket.accept(request)(socket => socket.messages.evalSink(socket.send).foreachDrop)
      case _        => HttpResponse(404)

// A handler written out, with the request whole.
def whole: HttpHandler = new HttpHandlerOf[{}]:
  def apply(using s: Scope^, a: Async^)(request: HttpRequest[ByteSource^{s}]): HttpResponse[HttpBody^{s}] =
    HttpResponse(200, request.headers, HttpBody.Source(request.body))

def serve(listener: StreamServer^, ticks: Stream[Chunk[Byte]]^, shutdown: Shutdown)(using Io[Interface], Async^): Unit =
  HttpServer.serve(listener, ContentEncoding.handler(handler(ticks)), shutdown = shutdown)
