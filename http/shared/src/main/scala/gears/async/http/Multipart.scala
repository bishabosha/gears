package gears.async.http

import gears.async.Async
import gears.async.streams.ByteSource

import java.nio.charset.StandardCharsets.ISO_8859_1
import java.nio.charset.StandardCharsets.UTF_8

import language.experimental.captureChecking

/** One part of a body of several parts: its headers, and what it carries. A part of a form says what it is with
  * `Content-Disposition`: the name of the field it is of, and the name of the file it was, if it was one.
  */
final case class MultipartPart(headers: Seq[Header], body: Array[Byte]):

  def header(name: String): Option[String] = Http1.header(headers, name)

  /** What `Content-Disposition` says of the part, by name, the names in lower case: `name`, `filename`, and whatever
    * else there is.
    */
  lazy val disposition: Map[String, String] =
    header("Content-Disposition").fold(Map.empty)(Multipart.parameters)

  /** The name of the form's field that the part is of, where it says. */
  def name: Option[String] = disposition.get("name")

  /** The name of the file the part was, where it says it was one. */
  def fileName: Option[String] = disposition.get("filename")

  /** What kind of thing the part carries, where it says. */
  def contentType: Option[String] = header("Content-Type")

  /** What the part carries, as text in UTF-8. */
  def text: String = new String(body, UTF_8)

object MultipartPart:

  /** A part of a form: the field `name`, carrying `body`, which was the file `fileName` if one is named, and is of
    * `contentType` if one is said.
    */
  def form(
      name: String,
      body: Array[Byte],
      fileName: Option[String] = None,
      contentType: Option[String] = None
  ): MultipartPart =
    val disposition =
      "form-data; name=" + Multipart.quoted(name) + fileName.fold("")("; filename=" + Multipart.quoted(_))
    MultipartPart(Seq(Header("Content-Disposition", disposition)) ++ contentType.map(Header("Content-Type", _)), body)

  /** A part of a form that is text: the field `name`, with `value` in UTF-8. */
  def text(name: String, value: String): MultipartPart = form(name, value.getBytes(UTF_8))

/** Bodies of several parts, as a form is sent with files in it (`multipart/form-data`, RFC 7578): read whole into their
  * parts, and made whole of them, in memory.
  * {{{
  * val parts = Multipart.read(incoming.request, most = 10_000_000)
  * val title = parts.find(_.name.contains("title")).map(_.text)
  * }}}
  */
object Multipart:

  /** What `contentType` says is between the parts of its body, if it says. */
  def boundary(contentType: String): Option[String] = parameters(contentType).get("boundary").filter(_.nonEmpty)

  /** The parameters of a header's value, which follow its first `;`: by name, the names in lower case, with the quotes
    * of those that are quoted taken off.
    */
  def parameters(value: String): Map[String, String] =
    val found = Map.newBuilder[String, String]
    var at = value.indexOf(';')
    while at >= 0 && at < value.length do
      var end = at + 1
      var inside = false
      while end < value.length && (inside || value.charAt(end) != ';') do
        if value.charAt(end) == '"' then inside = !inside
        else if value.charAt(end) == '\\' && inside then end += 1
        end += 1
      val parameter = value.substring(at + 1, math.min(end, value.length))
      val equals = parameter.indexOf('=')
      if equals > 0 then
        val said = parameter.substring(equals + 1).trim
        val plain =
          if said.length >= 2 && said.startsWith("\"") && said.endsWith("\"") then
            val inner = new StringBuilder
            var i = 1
            while i < said.length - 1 do
              if said.charAt(i) == '\\' && i + 1 < said.length - 1 then i += 1
              inner.append(said.charAt(i))
              i += 1
            inner.toString
          else said
        found += parameter.substring(0, equals).trim.toLowerCase -> plain
      at = if end < value.length then end else -1
    found.result()

  /** `text` in quotes, as a parameter's value is written. */
  private[http] def quoted(text: String): String =
    "\"" + text.replace("\\", "\\\\").replace("\"", "\\\"") + "\""

  private def find(bytes: Array[Byte], what: Array[Byte], from: Int): Int =
    var at = math.max(from, 0)
    while at <= bytes.length - what.length do
      var i = 0
      while i < what.length && bytes(at + i) == what(i) do i += 1
      if i == what.length then return at
      at += 1
    -1

  private val Break = "\r\n".getBytes(ISO_8859_1)

  /** The parts of `body`, which `boundary` is between, in the order they come. What comes before the first of them, and
    * after the last, is passed over. A body that is not made as such a body is fails with an `HttpException`, as the
    * fault of who sent it (400).
    */
  def parse(body: Array[Byte], boundary: String): Seq[MultipartPart] =
    def wrong(what: String): Nothing = throw new HttpException(s"A body of several parts $what", 400)
    val mark = ("--" + boundary).getBytes(ISO_8859_1)
    val next = ("\r\n--" + boundary).getBytes(ISO_8859_1)
    val found = Seq.newBuilder[MultipartPart]
    // The first is at the very beginning, or at the beginning of a line.
    var at =
      if find(body, mark, 0) == 0 then 0
      else
        val later = find(body, next, 0)
        if later < 0 then wrong("with nothing between them") else later + 2
    var more = true
    while more do
      at += mark.length
      if at + 1 < body.length && body(at) == '-' && body(at + 1) == '-' then more = false
      else
        // The rest of the line the mark is on, which may be spaces, and then the part's own lines.
        val line = find(body, Break, at)
        if line < 0 then wrong("that ends in the middle of one")
        val (headers, start) =
          if find(body, Break, line + 2) == line + 2 then (Nil, line + 4)
          else
            val blank = find(body, "\r\n\r\n".getBytes(ISO_8859_1), line)
            if blank < 0 then wrong("that ends in the middle of one")
            val lines = new String(body, line + 2, blank - line - 2, UTF_8).split("\r\n").toSeq
            val read = lines.map { line =>
              val colon = line.indexOf(':')
              if colon <= 0 then wrong("with a header that is not one")
              Header(line.substring(0, colon).trim, line.substring(colon + 1).trim)
            }
            (read, blank + 4)
        // A part with nothing in it ends where it begins: the line break before the mark is the one after its headers.
        val end = find(body, next, start - 2)
        if end < 0 then wrong("that ends in the middle of one")
        found += MultipartPart(
          headers,
          java.util.Arrays.copyOfRange(body, math.min(start, end + 2), math.max(start, end))
        )
        at = end + 2
    found.result()

  /** The parts of the body of `request`, which is read whole, up to `most` bytes: beyond that, and where the request
    * does not say that its body is of several parts, or what is between them, it fails with an `HttpException` (413,
    * 415, 400).
    */
  def read[C^](request: HttpRequest[ByteSource^{C}], most: Long = Long.MaxValue)(using
      Async^
  ): Seq[MultipartPart] =
    val kind = request.header("Content-Type").getOrElse("")
    if !kind.trim.toLowerCase.startsWith("multipart/") then throw new HttpException("Not a body of several parts", 415)
    val between = boundary(kind).getOrElse {
      throw new HttpException("A body of several parts that does not say what is between them", 400)
    }
    parse(Http1.all(request.body, most), between)

  /** Something to put between `parts`, that is in none of them. */
  def boundaryFor(parts: Seq[MultipartPart]): String =
    val random = new java.util.Random()
    var chosen = ""
    while chosen.isEmpty || parts.exists(part => find(part.body, chosen.getBytes(ISO_8859_1), 0) >= 0) do
      chosen = "gears-" + java.lang.Long.toHexString(random.nextLong()) + java.lang.Long.toHexString(random.nextLong())
    chosen

  /** `parts` as the bytes of a body, with `boundary` between them, which is to be in none of them. */
  def bytes(parts: Seq[MultipartPart], boundary: String): Array[Byte] =
    val out = new java.io.ByteArrayOutputStream
    def line(text: String): Unit = out.write((text + "\r\n").getBytes(UTF_8))
    for part <- parts do
      line("--" + boundary)
      for header <- part.headers do
        if header.name.exists(c => c == '\r' || c == '\n' || c == ':') || header.value.exists(c =>
            c == '\r' || c == '\n'
          )
        then throw new IllegalArgumentException(s"Not a header that a part can have: `${header.name.take(40)}`")
        line(s"${header.name}: ${header.value}")
      line("")
      out.write(part.body)
      line("")
    line("--" + boundary + "--")
    out.toByteArray

  /** `parts` as a body, and the header that says what it is and what is between them, for a request or a response:
    * `multipart/form-data`, unless told.
    */
  def body(parts: Seq[MultipartPart], kind: String = "multipart/form-data"): (Header, HttpBody) =
    val between = boundaryFor(parts)
    (Header("Content-Type", s"$kind; boundary=$between"), HttpBody.Bytes(bytes(parts, between)))
