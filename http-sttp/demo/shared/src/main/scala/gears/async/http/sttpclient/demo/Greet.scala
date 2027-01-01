package gears.async.http.sttpclient.demo

import gears.async.Async
import gears.async.http.direct.BlockingOps
import gears.async.http.sttpclient.GearsBackend
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.RegularFiles
import gears.async.io.Resolving
import gears.async.streams.Scope
import gears.async.streams.StreamApp

import sttp.client4.*

/** A client, written with sttp, of the demo server that is written with tapir (`httpTapirDemo`).
  * {{{
  * [url] [name]...
  * }}}
  * It asks the server at `url`, or `http://localhost:8080`, to greet each name, then says the names over the server's
  * web socket, and prints what it is answered.
  */
object Greet:

  def run(args: Seq[String])(using
      io: Io[IpStreams & Resolving & RegularFiles & BlockingOps],
      support: StreamApp.IoSupport,
      async: Async
  ): Unit =
    import support.console.printLine
    val server = args.headOption.getOrElse("http://localhost:8080")
    val names = if args.length > 1 then args.tail else Seq("gears")
    Scope:
      val backend = GearsBackend()
      for name <- names do
        val response = basicRequest.get(uri"$server/hello?name=$name").send(backend)
        printLine(response.body.merge)
      val socket = uri"$server/ws"
      val said = basicRequest
        .get(socket.scheme(if socket.scheme.contains("https") then "wss" else "ws"))
        .response(GearsBackend.asWebSocket { socket =>
          for name <- names do
            socket.sendText(name)
            printLine(socket.receiveText())
        })
        .send(backend)
      for refused <- said.body.left do printLine(refused)
