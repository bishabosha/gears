package gears.async.http.demo

import gears.async.Async
import gears.async.http.*
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.RegularFiles
import gears.async.io.Resolving
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.tcp

import scala.concurrent.duration.*

/** A server of HTTP that runs until the process is told to end, as with Ctrl-C, when the program is cancelled and what
  * it holds is released.
  * {{{
  * server [port] [directory]
  * }}}
  *   - `/hello` is answered at once
  *   - `/slow` after a second
  *   - `/events` with an event every 100 ms, for as long as the server runs
  *   - anything else with the file it leads to in the directory, where one is named
  */
object Server:

  def run(
      args: Seq[String]
  )(using io: Io[IpStreams & Resolving & RegularFiles], support: StreamApp.IoSupport, spawn: Async.Spawn): Unit =
    val port = args.headOption.fold(8080)(_.toInt)
    val files: HttpHandler | Null = if args.length > 1 then StaticFiles.handler(args(1)) else null
    val handler: HttpHandler = HttpHandler: request =>
      request.target match
        case "/hello" => HttpResponse(200, Nil, HttpBody.text("hello\n"))
        case "/slow"  =>
          io.sleep(1000)
          HttpResponse(200, Nil, HttpBody.text("at last\n"))
        case "/events" =>
          var sent = 0
          ServerSentEvents.response(Stream.ticks(100.millis).map { _ =>
            sent += 1
            ServerSentEvent(s"tick $sent")
          })
        case _ =>
          if files != null then files(request)
          else HttpResponse(404, Nil, HttpBody.text("nothing here\n"))
    Scope:
      // Said as the scope ends, which it does when the program is cancelled: after the listener has been closed.
      Scope.bracket(())(_ => support.console.printLine("stopped"))
      val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, port))
      support.console.printLine(s"listening on ${listener.address.asInstanceOf[IpSocketAddress].port}")
      HttpServer.serve(listener, ContentEncoding.handler(handler))
