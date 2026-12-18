package gears.async.http.tapirserver.demo

import gears.async.Async
import gears.async.http.direct.BlockingOps
import gears.async.http.direct.Direct
import gears.async.http.direct.GearsStreams
import gears.async.http.tapirserver.GearsServer
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpStreams
import gears.async.io.RegularFiles
import gears.async.io.Resolving
import gears.async.streams.Stream
import gears.async.streams.StreamApp

import scala.concurrent.duration.*

import sttp.capabilities.WebSockets
import sttp.tapir.*
import sttp.tapir.server.ServerEndpoint

/** Tapir's example of a web socket and a plain endpoint in one server (`WebSocketNettySyncServer`), as it is written
  * over gears: `ws://localhost:8080/ws` says back in capitals what it is sent, and
  * `http://localhost:8080/hello?name=...` greets.
  */
object WebSocketServer:

  type Pipe[A, B] = Stream[A] => Stream[B]

  // The web socket endpoint
  val wsEndpoint =
    endpoint.get
      .in("ws")
      .out(webSocketBody[String, CodecFormat.TextPlain, String, CodecFormat.TextPlain](GearsStreams))

  // Your processor transforming a stream of requests into a stream of responses
  val wsPipe: Pipe[String, String] = requestStream => requestStream.map(_.toUpperCase)

  // Alternative logic (not used here): what the client sends is read and passed over, and the time is sent every
  // second, for as long as the socket is open.
  def wsPipe2(using Io[?]): Pipe[String, String] = requestStream =>
    val ticks = Stream.ticks(1.second).map(_ => System.currentTimeMillis().toString)
    Stream.merge(ticks, requestStream.filter(_ => false))

  // The WebSocket endpoint, builds the pipeline in serverLogicSuccess
  val wsServerEndpoint: ServerEndpoint[GearsStreams & WebSockets, Direct] =
    wsEndpoint.serverLogicSuccess[Direct](_ => wsPipe)

  // A regular /GET endpoint
  val helloWorldEndpoint =
    endpoint.get.in("hello").in(query[String]("name")).out(stringBody)

  val helloWorldServerEndpoint: ServerEndpoint[GearsStreams & WebSockets, Direct] =
    helloWorldEndpoint.serverLogicSuccess[Direct](name => s"Hello, $name!")

  def run()(using
      io: Io[IpStreams & Resolving & RegularFiles & BlockingOps],
      support: StreamApp.IoSupport,
      spawn: Async.Spawn
  ): Unit =
    GearsServer()
      .host(IpAddress.IPv4Any)
      .port(8080)
      .addEndpoints(List(wsServerEndpoint, helloWorldServerEndpoint))
      .startAndWait(binding => support.console.printLine(s"listening on ${binding.port}"))
