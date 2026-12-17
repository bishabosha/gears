package gears.async.http

import gears.async.Async
import gears.async.io.Io
import gears.async.io.RegularFiles
import gears.async.streams.Chunk
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.files.file

import java.io.IOException
import java.nio.charset.StandardCharsets.UTF_8

import language.experimental.captureChecking

/** The files of a directory, served as they are. */
object StaticFiles:

  /** A handler that answers a request with the file its path leads to, in the directory `root`.
    *
    * A path that leads to a directory and ends in `/` is answered with the file named `index` in it, and with nothing
    * (404) where there is none: what is in a directory is not listed. One that leads to a directory and does not end in
    * `/` is sent to the one that does (301), so that what the page links to is found beside it. A path with `..` in it
    * leads to nothing, as does one to what is neither a file nor a directory. A link in the directory is followed to
    * what is itself in the directory, and one that leads out of it leads to nothing: what is served is in `root`, by
    * where it really is (`FileStatus.real`). Where `root` really is is asked once, as the first request is answered,
    * and it is not to be moved while it is served.
    *
    * Only `GET` and `HEAD` are answered. A file is said to be of the kind its name ends in, of the size and the time of
    * its last change that the system tells (`IoSupport.fileStatus`), with a tag made of the two: a client that has it
    * already (`If-None-Match`, `If-Modified-Since`) is told so (304), and one that asks for a part of it (`Range`, of
    * one part) is sent that part (206). The file is read as it is written, and is open until the request is answered.
    */
  def handler(root: String, index: String = "index.html")(using Io[RegularFiles], StreamApp.IoSupport): HttpHandler =
    val base = if root.length > 1 && root.endsWith("/") then root.dropRight(1) else root
    val served = new java.util.concurrent.atomic.AtomicReference[String | Null](null)
    HttpHandler: incoming =>
      if incoming.method != "GET" && incoming.method != "HEAD" then
        HttpResponse(405, Seq(Header("Allow", "GET, HEAD")), HttpBody.Empty)
      else
        val target = incoming.target
        val asked = target.indexOf('?') match
          case -1 => target
          case at => target.substring(0, at)
        val path = decoded(asked)
        val parts = if path == null then null else segments(path)
        if path == null then HttpResponse(400)
        else if parts == null then HttpResponse(404)
        else
          val support = summon[StreamApp.IoSupport]
          val at = if parts.isEmpty then base else s"$base/${parts.mkString("/")}"
          var within = served.get()
          if within == null then
            val whole = support.fileStatus(base)
            if whole != null && whole.directory then
              // What is in it begins as it does, and with what parts the names of a path.
              within = if whole.real.endsWith("/") then whole.real else whole.real + "/"
              served.set(within)
          def inside(status: StreamApp.FileStatus | Null): StreamApp.FileStatus | Null =
            if status == null || within == null then null
            else if status.real.startsWith(within) || status.real + "/" == within then status
            else null
          val found = inside(support.fileStatus(at))
          if found == null then HttpResponse(404)
          else if found.directory then
            if !path.endsWith("/") then
              HttpResponse(301, Seq(Header("Location", asked + "/" + target.substring(asked.length))), HttpBody.Empty)
            else
              val file = inside(support.fileStatus(s"$at/$index"))
              if file == null || !file.regular then HttpResponse(404)
              else sent(incoming, index, file)
          else if !found.regular || path.endsWith("/") then HttpResponse(404)
          else sent(incoming, parts.last, found)

  /** The answer that is the file asked for as `name`, which is as `status` says and is read from where it really is:
    * all of it, a part, or that the client has it.
    */
  private def sent(incoming: Incoming^, name: String, status: StreamApp.FileStatus)(using
      Io[RegularFiles],
      StreamApp.IoSupport,
      Async^
  ): HttpResponse[HttpBody^{incoming}] =
    val size = status.size
    // To the second, which is as fine as a time in a header is.
    val modified = status.modified / 1000 * 1000
    val changed = HttpServer.date(modified)
    val tag = s"\"${java.lang.Long.toHexString(status.modified)}-${java.lang.Long.toHexString(size)}\""
    val told = Seq(
      Header("Last-Modified", changed),
      Header("ETag", tag),
      Header("Accept-Ranges", "bytes")
    )
    val has = incoming.header("If-None-Match") match
      case Some(tags) => tags.trim == "*" || tags.split(',').exists(one => one.trim.stripPrefix("W/") == tag)
      case None       =>
        incoming.header("If-Modified-Since").map(time).exists(since => since >= 0 && modified <= since)
    if has then HttpResponse(304, told, HttpBody.Empty)
    else
      val kind = Header("Content-Type", contentType(name))
      val path = status.real
      // A part is asked for of the file as the client knows it: of another, it is sent the whole.
      val same = incoming.header("If-Range").forall(known => known.trim == tag || known.trim == changed)
      val part = if same then incoming.header("Range").map(ranged(_, size)).getOrElse(Whole) else Whole
      part match
        case Unmet =>
          HttpResponse(416, Seq(Header("Content-Range", s"bytes */$size")), HttpBody.Empty)
        case Whole =>
          HttpResponse(200, kind +: told, body(incoming, path, 0, size))
        case Part(from, until) =>
          val range = Header("Content-Range", s"bytes $from-${until - 1}/$size")
          HttpResponse(206, kind +: range +: told, body(incoming, path, from, until))

  /** The bytes of the file at `path` from `from` to before `until`, read as they are written: or how many there are, to
    * a request that asks only that.
    */
  private def body(incoming: Incoming^, path: String, from: Long, until: Long)(using
      Io[RegularFiles],
      StreamApp.IoSupport,
      Async^
  ): HttpBody^{incoming} =
    if incoming.method == "HEAD" then HttpBody.Streamed(Stream.empty, Some(until - from))
    else if until == from then HttpBody.Empty
    else
      val in = file.open(path)(using summon, summon)(using incoming.scope, summon)
      var at = from
      val stream = Stream.untilNull[Chunk[Byte]]:
        if at >= until then null
        else
          val bytes = in.read(at, math.min(in.bufferSize.toLong, until - at).toInt)
          // Shorter than it was said to be when it was asked after: the answer is not all there, and fails.
          if bytes.isEmpty then throw new IOException(s"A file of $at bytes that was to have $until: $path")
          at += bytes.size
          bytes
      HttpBody.Streamed(stream, Some(until - from))

  /** What of a file a request asks for. */
  private sealed trait Asked
  private case object Whole extends Asked
  private case object Unmet extends Asked
  private final case class Part(from: Long, until: Long) extends Asked

  /** What `header`, a `Range`, asks for of a file of `size` bytes. What is not understood, or is of several parts, is
    * passed over, and the whole file is sent, as it would be to a request that did not ask.
    */
  private def ranged(header: String, size: Long): Asked =
    val text = header.trim
    if !text.startsWith("bytes=") || text.contains(',') then Whole
    else
      val range = text.substring(6).trim
      val dash = range.indexOf('-')
      if dash < 0 then Whole
      else
        val first = number(range.substring(0, dash).trim)
        val last = number(range.substring(dash + 1).trim)
        if first == Absent && last >= 0 then // the last so many bytes
          if last == 0 then Unmet else Part(math.max(0, size - last), size)
        else if first >= 0 && last == Absent then if first >= size then Unmet else Part(first, size)
        else if first >= 0 && last >= first then if first >= size then Unmet else Part(first, math.min(last + 1, size))
        else Whole

  private val Absent = -1L
  private val Wrong = -2L

  /** The number that `text` is, `Absent` if there is no text, and `Wrong` if it is no number that a file has. */
  private def number(text: String): Long =
    if text.isEmpty then Absent
    else if text.length > 18 || !text.forall(c => c >= '0' && c <= '9') then Wrong
    else text.toLong

  /** The path that `raw` says, what is written in it by its bytes' numbers (`%2F`) made the characters they are of:
    * `null` if it is not a path, as one with a number that is none, or with no character at all in it (`%00`).
    */
  private def decoded(raw: String): String | Null =
    if !raw.startsWith("/") then null
    else if raw.indexOf('%') < 0 then if raw.indexOf(0) >= 0 then null else raw
    else
      val bytes = new java.io.ByteArrayOutputStream(raw.length)
      var at = 0
      var well = true
      while well && at < raw.length do
        val c = raw.charAt(at)
        if c != '%' then
          // What is not of the few characters a path is written in is taken as it would be written.
          bytes.write(c.toString.getBytes(UTF_8))
          at += 1
        else
          val high = if at + 2 < raw.length then hex(raw.charAt(at + 1)) else -1
          val low = if high >= 0 then hex(raw.charAt(at + 2)) else -1
          if low < 0 || (high == 0 && low == 0) then well = false
          else
            bytes.write(high * 16 + low)
            at += 3
      if !well then null
      else
        val text = new String(bytes.toByteArray, UTF_8)
        // Bytes that are no text are no name of a file here.
        if text.indexOf('�') >= 0 then null else text

  private def hex(c: Char): Int =
    if c >= '0' && c <= '9' then c - '0'
    else if c >= 'a' && c <= 'f' then c - 'a' + 10
    else if c >= 'A' && c <= 'F' then c - 'A' + 10
    else -1

  /** The names that `path` goes through, in turn: `null` if one of them is `..`, which leads out of where it is. */
  private def segments(path: String): Seq[String] | Null =
    val names = path.split('/').toSeq.filter(name => name.nonEmpty && name != ".")
    if names.contains("..") then null else names

  /** When `text` says, as a time is written in a header (`Sun, 06 Nov 1994 08:49:37 GMT`), in milliseconds since 1970
    * began: -1 if it is not written so.
    */
  private[http] def time(text: String): Long =
    val parts = text.trim.split(' ')
    if parts.length != 6 || parts(5) != "GMT" then -1
    else
      val clock = parts(4).split(':')
      val month = Months.indexOf(parts(2))
      val day = number(parts(1))
      val year = number(parts(3))
      if clock.length != 3 || month < 0 || day < 1 || day > 31 || year < 1970 || year > 9999 then -1
      else
        val hour = number(clock(0))
        val minute = number(clock(1))
        val second = number(clock(2))
        if hour < 0 || hour > 23 || minute < 0 || minute > 59 || second < 0 || second > 60 then -1
        else
          // Days since 1970 began, of a date in the calendar that is used now.
          val y = if month < 2 then year - 1 else year
          val era = y / 400
          val yearOfEra = y - era * 400
          val m = month + 1
          val dayOfYear = (153 * (if m > 2 then m - 3 else m + 9) + 2) / 5 + day - 1
          val dayOfEra = yearOfEra * 365 + yearOfEra / 4 - yearOfEra / 100 + dayOfYear
          val days = era * 146097 + dayOfEra - 719468
          (days * 86400 + hour * 3600 + minute * 60 + second) * 1000

  private val Months = Seq("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")

  /** What a file is, by how its name ends: bytes of no kind that is known, where it ends in nothing known. */
  private[http] def contentType(path: String): String =
    val name = path.substring(path.lastIndexOf('/') + 1)
    val dot = name.lastIndexOf('.')
    val ending = if dot < 0 then "" else name.substring(dot + 1).toLowerCase
    Kinds.getOrElse(ending, "application/octet-stream")

  private val Kinds: Map[String, String] = Map(
    "html" -> "text/html; charset=utf-8",
    "htm" -> "text/html; charset=utf-8",
    "css" -> "text/css; charset=utf-8",
    "js" -> "text/javascript; charset=utf-8",
    "mjs" -> "text/javascript; charset=utf-8",
    "json" -> "application/json",
    "map" -> "application/json",
    "webmanifest" -> "application/manifest+json",
    "xml" -> "application/xml",
    "txt" -> "text/plain; charset=utf-8",
    "md" -> "text/markdown; charset=utf-8",
    "csv" -> "text/csv; charset=utf-8",
    "svg" -> "image/svg+xml",
    "png" -> "image/png",
    "jpg" -> "image/jpeg",
    "jpeg" -> "image/jpeg",
    "gif" -> "image/gif",
    "webp" -> "image/webp",
    "avif" -> "image/avif",
    "ico" -> "image/x-icon",
    "woff" -> "font/woff",
    "woff2" -> "font/woff2",
    "ttf" -> "font/ttf",
    "otf" -> "font/otf",
    "wasm" -> "application/wasm",
    "pdf" -> "application/pdf",
    "zip" -> "application/zip",
    "gz" -> "application/gzip",
    "mp3" -> "audio/mpeg",
    "ogg" -> "audio/ogg",
    "wav" -> "audio/wav",
    "mp4" -> "video/mp4",
    "webm" -> "video/webm"
  )
