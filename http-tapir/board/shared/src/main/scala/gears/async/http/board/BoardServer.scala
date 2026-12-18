package gears.async.http.board

import gears.async.Async
import gears.async.http.ConnectionInfo
import gears.async.http.HttpServer
import gears.async.http.ServerSentEvent
import gears.async.http.ServerSentEvents
import gears.async.http.direct.BlockingOps
import gears.async.http.direct.Direct
import gears.async.http.direct.GearsStreams
import gears.async.http.tapirserver.TapirServer
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpStreams
import gears.async.io.RegularFiles
import gears.async.io.Resolving
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Shutdown
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.files.file
import gears.async.tls.TlsContext

import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.duration.*

import sttp.capabilities.WebSockets
import sttp.model.MediaType
import sttp.model.StatusCode
import sttp.model.headers.Cookie
import sttp.model.headers.CookieValueWithMeta
import sttp.tapir.*
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.CustomiseInterceptors
import sttp.tapir.server.interceptor.log.DefaultServerLog
import upickle.default.write

/** The board's server: the logic of each of `Api`'s endpoints, and the page that a browser is given to use them with.
  *
  * What is pinned to a note is kept in a file of the program's own, written as it arrives and read as it is sent, and
  * removed when the server stops (`scope`, which is the server's).
  */
final class BoardServer(platform: String, scope: Scope)(using
    io: Io[IpStreams & Resolving & RegularFiles & BlockingOps],
    support: StreamApp.IoSupport
):
  import BoardServer.*

  private type Served = ServerEndpoint[GearsStreams & WebSockets, Direct]
  private type Refusal = (StatusCode, Refused)

  val board = new Board
  private val sessions = new Sessions
  private val started = System.nanoTime()
  private var filed = 0

  for (text, color, x, y) <- Welcome do board.create("gears", NewNote(text, color, x, y))

  private def refusal(status: StatusCode, why: String): Refusal = (status, Refused(why))

  private def missing(id: Long): Refusal = refusal(StatusCode.NotFound, s"There is no note $id")

  /** Who asks, and by what token: of the token said outright before the cookie's. */
  private def known(said: (Option[String], Option[String])): Option[(String, String)] =
    said(0).orElse(said(1)).flatMap(token => sessions.named(token).map((_, token)))

  /** Who asks, where the endpoint is for those who were let in only. */
  private def letIn(said: (Option[String], Option[String])): Either[Refusal, String] =
    known(said).map(_(0)).toRight(refusal(StatusCode.Unauthorized, "Not signed in: POST a name to /api/login"))

  private def cookie(token: String, secure: Boolean, forSeconds: Long): CookieValueWithMeta =
    CookieValueWithMeta.unsafeApply(
      token,
      maxAge = Some(forSeconds),
      path = Some("/"),
      secure = secure,
      httpOnly = true, // not for the page's script to read: the browser sends it, and that is all
      sameSite = Some(Cookie.SameSite.Strict)
    )

  private val login: Served =
    Api.login.in(TapirServer.connection).serverLogic[Direct] { (asked, connection) =>
      sessions.open(asked.name) match
        case Left(why)      => Left(refusal(StatusCode.BadRequest, why))
        case Right(session) => Right((session, cookie(session.token, connection.tls.isDefined, 7 * 24 * 3600)))
    }

  private val logout: Served =
    Api.logout
      .serverSecurityLogic[Option[String], Direct](said => Right(known(said).map(_(1))))
      .serverLogicSuccess { token => _ =>
        token.foreach(sessions.close)
        cookie("", secure = false, forSeconds = 0)
      }

  private val me: Served =
    Api.me.serverSecurityLogic[String, Direct](letIn).serverLogicSuccess(name => _ => Who(name))

  private val info: Served =
    Api.info.in(TapirServer.connection).serverLogicSuccess[Direct] { connection =>
      Info(
        platform,
        connection.version,
        connection.tls.map(tls => (tls.version :: tls.protocol.map(p => s"ALPN $p").toList).mkString(", ")),
        connection.peerAddress.toString,
        board.count,
        board.people,
        board.watching,
        (System.nanoTime() - started) / 1_000_000_000L
      )
    }

  private val notes: Served =
    Api.notes.serverLogicSuccess[Direct](author => board.all.filter(note => author.forall(_ == note.author)))

  private val create: Served =
    Api.create.serverSecurityLogic[String, Direct](letIn).serverLogic { name => asked =>
      board.create(name, asked).left.map(refusal(StatusCode.UnprocessableEntity, _))
    }

  private val change: Served =
    Api.change.serverSecurityLogic[String, Direct](letIn).serverLogic { name => (id, asked) =>
      board.change(id, name, asked) match
        case None          => Left(missing(id))
        case Some(changed) => changed.left.map(refusal(StatusCode.UnprocessableEntity, _))
    }

  private val remove: Served =
    Api.remove.serverSecurityLogic[String, Direct](letIn).serverLogic { name => id =>
      if board.remove(id, name) then Right(()) else Left(missing(id))
    }

  /** Keeps what is sent in a file of its own, written a chunk at a time as it arrives, and pins it to the note. What is
    * longer than a file may be is read no further, and refused.
    */
  private def keep(id: Long, by: String, name: String, kind: Option[String], bytes: Stream[Chunk[Byte]])(using
      Async
  ): Either[Refusal, Note] =
    if board.get(id).isEmpty then Left(missing(id))
    else if synchronized { filed += 1; filed > MaxFiles } then
      Left(refusal(StatusCode.InsufficientStorage, s"No more than $MaxFiles files are kept by one run of the server"))
    else
      // The file is the server's, and is there until it stops: the scope may be added to from wherever this runs.
      val path = support.temporaryFile()(using scope)
      val sum = new Checksum
      var size = 0L
      Scope:
        val out = file.open(path, write = true)
        bytes
          .takeWhile(_ => size <= MaxFile)
          .foreach: chunk =>
            out.write(size, chunk)
            sum.add(chunk.toArray)
            size += chunk.size
      if size > MaxFile then Left(refusal(StatusCode.PayloadTooLarge, s"A file is of ${MaxFile >> 20} MB at the most"))
      else
        val said = Attachment(plain(name), kind.map(plain).filter(_.nonEmpty).getOrElse(Binary), size, sum.result)
        board.attach(id, by, said, path).toRight(missing(id))

  private val attach: Served =
    Api.attach.serverSecurityLogic[String, Direct](letIn).serverLogic { by => (id, name, kind, bytes) =>
      keep(id, by, name, kind, bytes)
    }

  private val attachForm: Served =
    Api.attachForm.serverSecurityLogic[String, Direct](letIn).serverLogic { by => (id, form) =>
      val part = form.file
      val name = part.fileName.getOrElse("file")
      keep(id, by, name, part.contentType.map(_.toString), Stream.of(ByteChunk.wrap(part.body): Chunk[Byte]))
    }

  private val attachment: Served =
    Api.attachment.serverLogic[Direct] { id =>
      board.pinned(id) match
        case None                 => Left(refusal(StatusCode.NotFound, s"Nothing is pinned to a note $id"))
        case Some((pinned, path)) =>
          // The file is open for as long as the stream is read, which is after this has returned.
          val read: Stream[Chunk[Byte]] = Stream.scoped(file.open(path).reads())
          Right((pinned.contentType, s"""attachment; filename="${pinned.name}"""", pinned.size, read))
    }

  private val exported: Served =
    Api.exported.serverLogicSuccess[Direct] { _ =>
      Stream(board.all*).map(note => ByteChunk.wrap((write(note) + "\n").getBytes(UTF_8)): Chunk[Byte])
    }

  /** The board's events for as long as they are read, with a line of nothing every so often, which keeps what stands
    * between from taking a quiet connection for a dead one.
    */
  private val events: Served =
    Api.events.serverSecurityLogic[Option[String], Direct](said => Right(known(said).map(_(0)))).serverLogicSuccess {
      who => _ =>
        Stream.scoped:
          val watching = board.watch(who)
          val ended = Shutdown()
          val told = watching.events.map { event =>
            ServerSentEvents.encoded(ServerSentEvent(write(event), Some(event.kind), Some(event.seq.toString)))
          } ++ Stream.evalSink(ended.request())
          Stream.merge(told, Stream.ticks(Beat).map(_ => StillThere).until(ended))
    }

  /** The board's events to a watcher, and what the watcher is doing to the others: until either end closes the socket,
    * when the watcher is no longer one.
    */
  private val live: Served =
    Api.live
      .serverSecurityLogic[Option[String], Direct](said => Right(known(said).map(_(0))))
      .serverLogicSuccess { who => _ => (said: Stream[WatcherSays]) =>
        Stream.scoped:
          val watching = board.watch(who)
          watching.events.concurrently(said.evalSink {
            case WatcherSays("moving", Some(id), Some(x), Some(y)) => board.moving(watching.id, who, id, x, y)
            case _                                                 => ()
          })
      }

  /** A file of the page, which is the same for as long as the server runs: a browser that has it is told so (`ETag`,
    * `If-None-Match`), and is not sent it again.
    */
  private def page(at: EndpointInput[Unit], kind: MediaType, content: String): Served =
    val tag = s""""${Checksum.of(content.getBytes(UTF_8))}""""
    endpoint.get
      .in(at)
      .in(header[Option[String]]("If-None-Match"))
      .out(statusCode)
      .out(header[String]("ETag"))
      .out(header("Cache-Control", "no-cache"))
      .out(stringBodyAnyFormat(Codec.string.format(Kind(kind)), UTF_8))
      .serverLogicSuccess[Direct] { has =>
        // Any of the tags the browser has, each as it is or as one of what was sent compressed is marked (`W/`).
        val same = has.exists(_.split(',').map(_.trim.stripPrefix("W/")).exists(had => had == tag || had == "*"))
        if same then (StatusCode.NotModified, tag, "") else (StatusCode.Ok, tag, content)
      }

  val endpoints: List[Served] = List(
    login,
    logout,
    me,
    info,
    notes,
    create,
    change,
    remove,
    attach,
    attachForm,
    attachment,
    exported,
    events,
    live,
    page("", MediaType.TextHtml, Page.html), // the path of nothing, and not every path, which no path is
    page("app.js", MediaType.TextJavascript, Page.script),
    page("style.css", MediaType.TextCss, Page.style)
  )

object BoardServer:

  /** The most that is pinned to one note, in bytes. */
  inline val MaxFile = 64L * 1024 * 1024

  /** The most files that one run of the server keeps: each is a file until the server stops. */
  inline val MaxFiles = 500

  private inline val Binary = "application/octet-stream"
  private val Beat = 20.seconds
  private val StillThere: Chunk[Byte] = ByteChunk.wrap(": still here\n\n".getBytes(UTF_8))

  private val Welcome = List(
    ("Welcome! Sign in with any name, then double-click the board to pin a note.", "yellow", 40, 40),
    ("Drag a note: everyone watching sees it move, over a web socket.", "blue", 300, 90),
    ("Drop a file on a note to pin it there. It is streamed to the server, and back.", "green", 120, 280)
  )

  private final case class Kind(mediaType: MediaType) extends CodecFormat

  /** Text that is to be put in a header: without what would end it, or the quotes it is put in. */
  private def plain(text: String): String = text.filter(c => c >= ' ' && c != '"' && c != '\\' && c != 127).take(120)

  /** How the server is run: where it listens, and by what certificate and key it is secured, each a file of PEM. */
  final case class Options(
      port: Int = 8080,
      everywhere: Boolean = false,
      tls: Option[(String, String)] = None,
      quiet: Boolean = false
  )

  /** The board's server as it is to be started: on `options.port`, secured by `context` where there is one, and keeping
    * its files for as long as the scope.
    */
  def described(options: Options, platform: String, context: TlsContext | Null)(using
      io: Io[IpStreams & Resolving & RegularFiles & BlockingOps],
      support: StreamApp.IoSupport
  )(using Scope): TapirServer =
    val server = new BoardServer(platform, summon[Scope])
    // Tapir's own log of what was asked and how it was answered, said on the console.
    val log = DefaultServerLog[Direct](
      doLogWhenReceived = _ => (),
      doLogWhenHandled = (said, _) => if !options.quiet then support.console.printLine(said),
      doLogAllDecodeFailures = (_, _) => (),
      doLogExceptions = (said, failure) => support.console.printLine(s"$said: $failure"),
      noLog = ()
    )
    val plain = TapirServer()
      .host(if options.everywhere then IpAddress.IPv4Any else IpAddress.IPv4Loopback)
      .port(options.port)
      .addEndpoints(server.endpoints)
      .interceptors(new CustomiseInterceptors[Direct, Any](_ => ()).serverLog(log).interceptors)
      // A watcher whose client has gone is found out then, and not when it is next told something.
      .settings(HttpServer.Settings(maxBody = MaxFile + (1 << 20), grace = 5.seconds, stopWhenGone = true))
      .compressed() // responses, and web sockets' messages, for the clients that ask
    context match
      case null => plain
      // HTTP/2 for the clients that offer to speak it, which browsers do, and HTTP/1.1 for the rest.
      case context: TlsContext => plain.secured(context.protocols("h2", "http/1.1"))

  /** Serves the board until the program is told to end, as with Ctrl-C: requests being answered then are answered, web
    * sockets are closed, and the files it kept are removed.
    */
  def run(options: Options, platform: String)(using
      io: Io[IpStreams & Resolving & RegularFiles & BlockingOps],
      support: StreamApp.IoSupport,
      spawn: Async.Spawn
  ): Unit = Scope:
    Scope.bracket(())(_ => support.console.printLine("stopped"))
    val context = options.tls.fold(null): (certificate, key) =>
      TlsContext.identity(Files.text(certificate), Files.text(key))
    described(options, platform, context).startAndWait: binding =>
      val scheme = if options.tls.isDefined then "https" else "http"
      support.console.printLine(s"The board ($platform) is at $scheme://localhost:${binding.port}/")

/** Files read whole. */
object Files:
  def text(path: String)(using Io[RegularFiles], StreamApp.IoSupport, Async): String = new String(bytes(path), UTF_8)

  def bytes(path: String)(using Io[RegularFiles], StreamApp.IoSupport, Async): Array[Byte] = Scope:
    val in = file.open(path)
    val all = new java.io.ByteArrayOutputStream
    var read = in.read(0L)
    while read.nonEmpty do
      all.write(read.toArray)
      read = in.read(all.size.toLong)
    all.toByteArray
