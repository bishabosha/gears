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
import gears.async.streams.files.file
import gears.async.streams.net.tcp
import gears.async.tls.Tls
import gears.async.tls.TlsContext

import scala.concurrent.duration.*

/** A server of HTTP that runs until the process is told to end, as with Ctrl-C, when the program is cancelled and what
  * it holds is released.
  * {{{
  * server [port] [directory] [--tls certificate.pem key.pem]
  * }}}
  *   - `/hello` is answered at once
  *   - `/slow` after a second
  *   - `/events` with an event every 100 ms, for as long as the server runs
  *   - `/echo` with the body it is sent, as it comes
  *   - `/form` with what is in the form it is sent, a line to each field or file (`curl -F name=value -F file=@path`)
  *   - `/socket` is a web socket that sends back what it is sent, compressed for a client that offers to
  *   - anything else with the file it leads to in the directory, where one is named
  *
  * With `--tls` it is asked over TLS (`https://`), as who the certificate says, by the key that is the certificate's:
  * each a file of PEM text, the key unencrypted and as PKCS #8 writes one (`BEGIN PRIVATE KEY`). Over TLS it speaks
  * HTTP/2 to a client that offers to, and HTTP/1.1 to the rest.
  */
object Server:

  def run(
      args: Seq[String]
  )(using io: Io[IpStreams & Resolving & RegularFiles], support: StreamApp.IoSupport, spawn: Async.Spawn): Unit =
    val flag = args.indexOf("--tls")
    if flag >= 0 && args.length < flag + 3 then
      throw new IllegalArgumentException(
        "--tls is followed by a certificate and its key: --tls certificate.pem key.pem"
      )
    val (named, secured) =
      if flag < 0 then (args, Seq.empty[String]) else (args.patch(flag, Nil, 3), args.slice(flag + 1, flag + 3))
    val port = named.headOption.fold(8080)(_.toInt)
    val files: HttpHandler | Null = if named.length > 1 then StaticFiles.handler(named(1)) else null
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
        case "/echo" => HttpResponse(200, Nil, HttpBody.Source(request.body))
        case "/form" =>
          val parts = Multipart.read(request.request, most = 16 * 1024 * 1024)
          HttpResponse(200, Nil, HttpBody.text(parts.map(described).mkString))
        case "/socket" =>
          WebSocket.accept(request.head, compress = true)(socket => socket.messages.foreach(socket.send))
        case _ =>
          if files != null then files(request)
          else HttpResponse(404, Nil, HttpBody.text("nothing here\n"))
    Scope:
      // Said as the scope ends, which it does when the program is cancelled: after the listener has been closed.
      Scope.defer(support.console.printLine("stopped"))
      val tls =
        if secured.isEmpty then null
        else Tls.server(TlsContext.identity(text(secured(0)), text(secured(1))).protocols("h2", "http/1.1"))
      val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, port))
      val bound = listener.address.asInstanceOf[IpSocketAddress].port
      support.console.printLine(s"listening on $bound: ${if tls == null then "http" else "https"}://localhost:$bound/")
      HttpServer.serve(listener, ContentEncoding.handler(handler), tls)

  /** What a field or a file of a form is, in a line: a field with its value, and a file with how long it is. */
  private def described(part: MultipartPart): String =
    val name = part.name.getOrElse("?")
    part.fileName match
      case Some(file) => s"$name: the file $file, of ${part.body.length} bytes\n"
      case None       => s"$name: ${part.text}\n"

  /** What is in the file at `path`, as text. */
  private def text(path: String)(using Io[RegularFiles], StreamApp.IoSupport, Async): String = Scope:
    val in = file.open(path)
    val bytes = new java.io.ByteArrayOutputStream
    var read = in.read(0L)
    while read.nonEmpty do
      bytes.write(read.toArray)
      read = in.read(bytes.size.toLong)
    new String(bytes.toByteArray, "UTF-8")
