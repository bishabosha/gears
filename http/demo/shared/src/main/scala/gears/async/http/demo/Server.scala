package gears.async.http.demo

import gears.async.Async
import gears.async.Future
import gears.async.http.*
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.Resolving
import gears.async.streams.Scope
import gears.async.streams.Shutdown
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.StreamApp.Signal
import gears.async.streams.net.tcp

import scala.concurrent.duration.*

/** A server of HTTP that runs until it is told to stop, by a signal, and then stops in good order: what it is answering
  * is answered, and the program ends.
  * {{{
  * server [port] [grace in seconds]
  * }}}
  *   - `/hello` is answered at once
  *   - `/slow` after a second
  *   - `/events` with an event every 100 ms, for as long as the server runs
  */
object Server:

  def run(
      args: Seq[String]
  )(using io: Io[IpStreams & Resolving], support: StreamApp.IoSupport, spawn: Async.Spawn): Unit =
    val port = args.headOption.fold(8080)(_.toInt)
    val grace = args.lift(1).fold(10)(_.toInt).seconds
    val shutdown = Shutdown()
    val handler: HttpHandler = HttpHandler: (request, body) =>
      request.target match
        case "/hello" => HttpResponse(200, Nil, HttpBody.text("hello\n"))
        case "/slow"  =>
          io.sleep(1000)
          HttpResponse(200, Nil, HttpBody.text("at last\n"))
        case "/events" =>
          var sent = 0
          // Which a server that is stopping ends, as nothing else would.
          ServerSentEvents.response(Stream.ticks(100.millis).until(shutdown).map { _ =>
            sent += 1
            ServerSentEvent(s"tick $sent")
          })
        case _ => HttpResponse(404, Nil, HttpBody.text("nothing here\n"))
    Scope:
      val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, port))
      val signals = support.signals(Signal.Interrupt, Signal.Terminate)
      val told = Future:
        val signal = signals.take(1).runToList.head
        support.console.printLine(s"told to stop ($signal)")
        shutdown.request()
      support.console.printLine(s"listening on ${listener.address.asInstanceOf[IpSocketAddress].port}")
      HttpServer.serve(
        listener,
        ContentEncoding.handler(handler),
        settings = HttpServer.Settings(grace = grace),
        shutdown = shutdown
      )
      told.cancel()
      support.console.printLine("stopped")
