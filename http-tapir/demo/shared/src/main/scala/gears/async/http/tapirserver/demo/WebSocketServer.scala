package gears.async.http.tapirserver.demo

import gears.async.Async
import gears.async.http.direct.BlockingOps
import gears.async.http.direct.GearsStreams
import gears.async.http.tapirserver.*
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.RegularFiles
import gears.async.io.Resolving
import gears.async.streams.Stream
import gears.async.streams.StreamApp

import sttp.tapir.*

/** Tapir's example of a web socket and a plain endpoint in one server (`WebSocketNettySyncServer`), as it is written
  * over gears: `ws://localhost:8080/ws` says back in capitals what it is sent, and
  * `http://localhost:8080/hello?name=...` greets. It listens on this machine's own address, at the port it is given, or
  * 8080.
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

  // The WebSocket endpoint, builds the pipeline in serverLogicSuccess
  val wsServerEndpoint: GearsServer.Endpoint =
    wsEndpoint.gearsLogicSuccess(_ => wsPipe)

  // A regular /GET endpoint
  val helloWorldEndpoint =
    endpoint.get.in("hello").in(query[String]("name")).out(stringBody)

  val helloWorldServerEndpoint: GearsServer.Endpoint =
    helloWorldEndpoint.gearsLogicSuccess(name => s"Hello, $name!")

  def run(args: Seq[String])(using
      io: Io[IpStreams & Resolving & RegularFiles & BlockingOps],
      support: StreamApp.IoSupport,
      spawn: Async.Spawn
  ): Unit =
    GearsServer()
      .port(args.headOption.fold(8080)(_.toInt))
      .addEndpoints(List(wsServerEndpoint, helloWorldServerEndpoint))
      .startAndWait(binding => support.console.printLine(s"listening on ${binding.port}"))
