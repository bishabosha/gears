package gears.async.http

import gears.async.Async
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.Connection
import gears.async.streams.net.StreamServer
import gears.async.tls.TlsServer

import java.io.IOException
import java.util.concurrent.CancellationException
import scala.util.Success
import scala.util.control.NonFatal

/** A server of HTTP over the streams' connections. */
object HttpServer:

  /** Serves the connections that `listener` accepts with `handler`, each beside the others, as many at once as the
    * listener has buffers for, until it is cancelled or the listener fails. With `tls`, each connection is secured with
    * it first, and a client that fails at that is dropped.
    * {{{
    * Scope(HttpServer.serve(tcp.bind(address), handler))
    * }}}
    */
  def serve(listener: StreamServer, handler: HttpHandler, tls: TlsServer | Null = null)(using Async): Unit =
    listener
      .sessions { accepted =>
        Stream
          .scoped {
            val connection = if tls == null then accepted else tls.secure(accepted)
            Stream.evalSink(serveConnection(connection, secure = tls != null, handler))
          }
          // What goes wrong with one connection is that connection's: its session's, so that a listener that fails
          // to accept is still the server's failure.
          .handleErrorWith {
            case _: IOException => Stream.empty
            case e              => throw e
          }
      }
      .parJoin(listener.connections)
      .foreachDrop

  /** Serves `connection` with `handler`, speaking HTTP/1.1: one request after another, until the client ends the
    * connection or one of them says it is the last, and then ends its output. `secure` says whether the connection is a
    * secured one, which a request's scheme is by.
    */
  def serveConnection(connection: Connection, secure: Boolean, handler: HttpHandler)(using Async): Unit =
    val http = new Http1(connection)
    var more = true
    while more do
      more =
        try exchange(http, secure, handler)
        catch
          case refused: HttpException =>
            // What could not be read is answered, and nothing more is read after it.
            val response = HttpResponse(refused.status, Nil, HttpBody.text(refused.getMessage))
            try write(http, response, "GET", "HTTP/1.1", kept = false)
            catch case e: IOException => ()
            false
    connection.endOfOutput()

  /** One request and its response: whether the connection is kept for another. */
  private def exchange(http: Http1, secure: Boolean, handler: HttpHandler)(using Async): Boolean =
    val head = http.readRequestHead()
    if head == null then false
    else
      val framed = http.requestBody(head)
      // A client that waits to be told before it sends its body is told as the body is first read.
      var waiting = head.header("Expect").exists(_.equalsIgnoreCase("100-continue"))
      val body =
        if !waiting then framed
        else
          new ByteSource:
            def readOrNull()(using Async): Chunk[Byte] | Null =
              if waiting then
                waiting = false
                http.writeResponseHead(ResponseHead(100, Nil))
              framed.readOrNull()
      // The request's own scope: its body is of it, and so may its answer be, which is written before it ends.
      Scope:
        val incoming = Incoming(
          HttpRequest(
            head.method,
            if secure then "https" else "http",
            head.header("Host").getOrElse(""),
            head.target,
            head.headers.filterNot(header => Own.exists(header.name.equalsIgnoreCase)),
            NoBody
          ),
          Lent(body)
        )
        val response =
          try handler(incoming)
          catch
            case e: CancellationException => throw e
            case e: HttpException         => HttpResponse(e.status, Nil, HttpBody.text(e.getMessage))
            case NonFatal(e)              => HttpResponse(500)
        // A body that was never asked for is not on its way: the connection is not read further.
        val kept = !waiting && Http1.keptAlive(head.version, head.headers)
        write(http, response, head.method, head.version, kept)

  /** Writes `response`, to a request of `method` and `version`: whether the connection is kept after it. */
  private def write(http: Http1, response: HttpResponse[HttpBody], method: String, version: String, kept: Boolean)(using
      Async
  ): Boolean =
    val code = response.status
    response.body match
      case HttpBody.Upgrade(run) if code == 101 =>
        // The connection is the other protocol's from here: its head says so, and nothing of HTTP follows it.
        val headers = response.headers.filterNot(header => Own.exists(header.name.equalsIgnoreCase)) :+
          Header("Connection", "Upgrade")
        http.writeResponseHead(ResponseHead(101, headers))
        run(http.upgraded())
        return false
      case HttpBody.Upgrade(_) =>
        throw new IllegalStateException(s"A change of protocol is agreed to with 101, and not $code")
      case _ => ()
    val bodiless = method == "HEAD" || code < 200 || code == 204 || code == 304
    val length = response.body.length
    // Without a length a body is in chunks, which HTTP/1.0 does not have: there it ends with the connection.
    val chunked = !bodiless && length.isEmpty && version == "HTTP/1.1"
    val keeping = kept && (bodiless || length.nonEmpty || chunked)
    val framing =
      if code < 200 || code == 204 then Nil
      else if chunked then Seq(Header("Transfer-Encoding", "chunked"))
      else length.map(length => Header("Content-Length", length.toString)).toSeq
    val headers = response.headers.filterNot(header => Own.exists(header.name.equalsIgnoreCase)) ++ framing ++
      (if keeping then Nil else Seq(Header("Connection", "close")))
    http.writeResponseHead(ResponseHead(code, headers))
    if bodiless then response.body.written(Success(()))
    else response.body.writeTo(http.bodySink(length, framed = chunked))
    keeping

  /** The headers that are for whoever speaks HTTP/1.1 to read and write, and not a handler: how a body is framed, what
    * becomes of the connection, and the host, which a request names as its authority.
    */
  private[http] val Own = Seq("Content-Length", "Transfer-Encoding", "Connection", "Host", "Expect")
