package gears.async.http.board

import gears.async.Async
import gears.async.http.direct.BlockingOps
import gears.async.http.sttpclient.GearsBackend
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.RegularFiles
import gears.async.io.Resolving
import gears.async.streams.Scope
import gears.async.streams.StreamApp
import gears.async.tls.TlsContext

import sttp.model.Uri

/** The board's program, a server or a client of one, by its first argument:
  * {{{
  * board serve [--port 8080] [--everywhere] [--tls certificate.pem key.pem] [--quiet]
  * board tour  [url] [--trust certificate.pem]
  * board watch [url] [--trust certificate.pem]
  * board post  [url] [--trust certificate.pem] --as name text...
  * }}}
  *   - `serve` is the board, at `http://localhost:8080/` unless told: a page for a browser, and `/api` for the rest.
  *     With `--tls` it is secured, and speaks HTTP/2 to those that offer to; `--everywhere` has it listen on every
  *     address of the machine, and not its own only.
  *   - `tour` walks through everything the server does, and says what it saw.
  *   - `watch` says what happens on the board, as it happens, until it is stopped (Ctrl-C).
  *   - `post` puts up a note.
  *
  * A client asks `http://localhost:8080` unless given a URL, and trusts the platform's authorities unless given a
  * certificate to trust instead, as one that the server made for itself is.
  */
object BoardApp:

  val Usage: String =
    """board serve [--port 8080] [--everywhere] [--tls certificate.pem key.pem] [--quiet]
      |board tour  [url] [--trust certificate.pem]
      |board watch [url] [--trust certificate.pem]
      |board post  [url] [--trust certificate.pem] --as name text...""".stripMargin

  /** The arguments that are not options, and the values of those that are, by name: each option takes `values(name)` of
    * what follows it.
    */
  private def parsed(args: Seq[String], values: Map[String, Int]): (Seq[String], Map[String, Seq[String]]) =
    var plain = Vector.empty[String]
    var options = Map.empty[String, Seq[String]]
    var left = args
    while left.nonEmpty do
      val head = left.head
      if head.startsWith("--") then
        val takes = values.getOrElse(head, throw new IllegalArgumentException(s"Not an option: $head\n$Usage"))
        if left.length <= takes then throw new IllegalArgumentException(s"$head is followed by $takes more\n$Usage")
        options += head -> left.slice(1, 1 + takes)
        left = left.drop(1 + takes)
      else
        plain :+= head
        left = left.tail
    (plain, options)

  def run(args: Seq[String], platform: String)(using
      io: Io[IpStreams & Resolving & RegularFiles & BlockingOps],
      support: StreamApp.IoSupport,
      spawn: Async.Spawn
  ): Unit =
    def say(line: String): Unit = support.console.printLine(line)
    args.headOption match
      case Some("serve") =>
        val (plain, options) = parsed(args.tail, Map("--port" -> 1, "--everywhere" -> 0, "--tls" -> 2, "--quiet" -> 0))
        if plain.nonEmpty then throw new IllegalArgumentException(s"Not understood: ${plain.mkString(" ")}\n$Usage")
        BoardServer.run(
          BoardServer.Options(
            port = options.get("--port").fold(8080)(_.head.toInt),
            everywhere = options.contains("--everywhere"),
            tls = options.get("--tls").map(files => (files(0), files(1))),
            quiet = options.contains("--quiet")
          ),
          platform
        )
      case Some(command @ ("tour" | "watch" | "post")) =>
        val (plain, options) = parsed(args.tail, Map("--trust" -> 1, "--as" -> 1))
        val (url, rest) = plain match
          case first +: rest if first.contains("://") => (first, rest)
          case rest                                   => ("http://localhost:8080", rest)
        val base = Uri.parse(url).fold(why => throw new IllegalArgumentException(s"Not a URL: $url ($why)"), identity)
        Scope:
          val context =
            options.get("--trust").fold(TlsContext.system)(file => TlsContext.trusting(Files.text(file.head)))
          val client = new BoardClient(base, GearsBackend(context, compressSockets = true))
          command match
            case "tour" => Tour.run(client, say)
            case "post" =>
              val name = options.getOrElse("--as", throw new IllegalArgumentException(s"Who is posting?\n$Usage")).head
              client.login(name)
              // Somewhere of its own, so that one does not cover another.
              val at = (System.nanoTime() / 1000 % 100000).toInt
              val note = client.create(NewNote(rest.mkString(" "), x = 260 + at % 520, y = 60 + at / 7 % 380))
              say(s"put up note ${note.id}")
              client.logout()
            case _ =>
              client.live: live =>
                say(s"watching $url (${if live.compressed then "compressed" else "not compressed"}): Ctrl-C to stop")
                var more = true
                while more do
                  live.next() match
                    case None        => more = false
                    case Some(event) => say(described(event))
                say("the server closed the socket")
      case _ => say(Usage)

  private def described(event: BoardEvent): String =
    val by = event.who.fold("")(who => s" by $who")
    event.kind match
      case "snapshot" => s"the board has ${event.notes.size} notes; watching: ${event.people.mkString(", ")}"
      case "people"   => s"watching: ${event.people.mkString(", ")}"
      case "moving"   =>
        s"note ${event.id.getOrElse(0L)} is being moved$by to ${event.x.getOrElse(0)}, ${event.y.getOrElse(0)}"
      case "deleted" => s"note ${event.id.getOrElse(0L)} was taken down$by"
      case kind      => event.note.fold(kind)(note => s"note ${note.id} was $kind$by: ${note.text}")
