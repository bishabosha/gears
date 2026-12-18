package gears.async.http

import gears.async.Async
import gears.async.streams.ByteChunk
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Stream
import gears.async.streams.Text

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
  * parts, and made whole of them, in memory, or read a piece at a time as they arrive (`pieces`).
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

  /** Where `what` first is in `bytes`, whole, from `from` on: -1 if it is not there. */
  private def find(bytes: Chunk[Byte], what: Array[Byte], from: Int = 0): Int =
    val last = bytes.size - what.length
    var at = bytes.indexOf(what(0), from)
    while at >= 0 && at <= last do
      var i = 1
      while i < what.length && bytes(at + i) == what(i) do i += 1
      if i == what.length then return at
      at = bytes.indexOf(what(0), at + 1)
    -1

  /** Whether `bytes` begin as `what` does, as far as they go. */
  private def begins(bytes: Chunk[Byte], what: Array[Byte]): Boolean =
    val count = math.min(bytes.size, what.length)
    var i = 0
    while i < count && bytes(i) == what(i) do i += 1
    i == count

  private val Break = "\r\n".getBytes(ISO_8859_1)

  /** A piece of a body of several parts, as it is read: the headers a part begins with, some of what it carries, as it
    * came, and its end. Each part is a `Head`, as many `Data` as it came in, none where it carries nothing, and an
    * `End`.
    */
  enum Piece:
    case Head(headers: Seq[Header])
    case Data(bytes: Chunk[Byte])
    case End

  private def wrong(what: String): Nothing = throw new HttpException(s"A body of several parts $what", 400)

  private inline val Before = 0 // the first mark is looked for
  private inline val Marked = 1 // a mark was read: what follows it says whether it was the last
  private inline val Heading = 2 // at the beginning of a line of a part's headers, or of the empty line after them
  private inline val Opening = 3 // at the empty line after the headers: what the part carries is about to begin
  private inline val Carrying = 4 // within what a part carries
  private inline val Over = 5 // the last mark was read

  /** Reads a body of several parts as it is given, a chunk at a time, cut anywhere: `piece` is told of each piece as
    * soon as it can be. What it holds is what may yet be the beginning of a mark, or the line it is in the middle of.
    */
  private final class Reader(boundary: String):
    private val mark = ("--" + boundary).getBytes(ISO_8859_1)
    private val next = ("\r\n--" + boundary).getBytes(ISO_8859_1)
    private var held: Chunk[Byte] = Chunk.empty
    private var state = Before
    private var first = true // nothing was passed over yet: a mark may be at the very beginning
    private var headers = Seq.newBuilder[Header]

    def read(bytes: Chunk[Byte], piece: Piece => Unit): Unit =
      held = held ++ bytes
      while step(piece) do ()

    /** There is no more: fails unless the last mark was read. */
    def end(): Unit =
      if state == Before then wrong("with nothing between them")
      else if state != Over then wrong("that ends in the middle of one")

    // Whether something was made of what is held, and more may be: false where more is to come first.
    private def step(piece: Piece => Unit): Boolean = state match
      case Before =>
        // The first is at the very beginning, or at the beginning of a line.
        if first && begins(held, mark) then
          if held.size < mark.length then false
          else
            held = held.drop(mark.length)
            state = Marked
            true
        else
          first = false
          val at = find(held, next)
          if at >= 0 then
            held = held.drop(at + next.length)
            state = Marked
            true
          else
            held = held.drop(held.size - (next.length - 1))
            false
      case Marked =>
        if held.size < 2 then false
        else if held(0) == '-' && held(1) == '-' then
          held = Chunk.empty
          state = Over
          false
        else
          // The rest of the line the mark is on, which may be spaces, and then the part's own lines.
          val line = find(held, Break)
          if line < 0 then false
          else
            held = held.drop(line + 2)
            headers = Seq.newBuilder[Header]
            state = Heading
            true
      case Heading =>
        val end = find(held, Break)
        if end < 0 then false
        else if end == 0 then
          piece(Piece.Head(headers.result()))
          state = Opening
          true
        else
          val line = Text.decode(held.take(end), UTF_8)
          val colon = line.indexOf(':')
          if colon <= 0 then wrong("with a header that is not one")
          headers += Header(line.substring(0, colon).trim, line.substring(colon + 1).trim)
          held = held.drop(end + 2)
          true
      case Opening =>
        // A part with nothing in it ends where it begins: the line break before the mark is the one after its headers.
        if !begins(held, next) then
          held = held.drop(2)
          state = Carrying
          true
        else if held.size < next.length then false
        else
          piece(Piece.End)
          held = held.drop(next.length)
          state = Marked
          true
      case Carrying =>
        val end = find(held, next)
        if end >= 0 then
          if end > 0 then piece(Piece.Data(held.take(end)))
          piece(Piece.End)
          held = held.drop(end + next.length)
          state = Marked
          true
        else
          // All but what may be the beginning of a mark.
          val (whole, rest) = held.splitAt(held.size - (next.length - 1))
          if whole.nonEmpty then piece(Piece.Data(whole))
          held = rest
          false
      case _ => false

  /** The pieces of a body of several parts, which `boundary` is between, as its bytes arrive, cut anywhere: what a part
    * carries is emitted as it comes, and held nowhere. What comes before the first part, and after the last, is passed
    * over. A body that is not made as such a body is fails the stream with an `HttpException`, as the fault of who sent
    * it (400).
    * {{{
    * incoming.body.reads.through(Multipart.pieces(boundary)).foreach:
    *   case Multipart.Piece.Head(headers) => // a part begins
    *   case Multipart.Piece.Data(bytes)   => // some of it
    *   case Multipart.Piece.End           => // it ends
    * }}}
    */
  def pieces(boundary: String)(bytes: Stream[Chunk[Byte]]^): Stream[Piece]^{bytes} =
    Stream.withEmitter[Piece] { emit =>
      val reader = new Reader(boundary)
      for chunk <- bytes do reader.read(chunk, piece => emit(piece))
      reader.end()
    }

  /** Puts the pieces of a body together, into its parts. */
  private final class Parts:
    val found = Seq.newBuilder[MultipartPart]
    private var headers = Seq.empty[Header]
    private var body: Chunk[Byte] = Chunk.empty
    def add(piece: Piece): Unit = piece match
      case Piece.Head(read)  => headers = read
      case Piece.Data(bytes) => body = body ++ bytes
      case Piece.End         =>
        found += MultipartPart(headers, body.toArray)
        body = Chunk.empty

  /** The parts of `body`, which `boundary` is between, in the order they come. What comes before the first of them, and
    * after the last, is passed over. A body that is not made as such a body is fails with an `HttpException`, as the
    * fault of who sent it (400).
    */
  def parse(body: Array[Byte], boundary: String): Seq[MultipartPart] =
    val reader = new Reader(boundary)
    val parts = new Parts
    reader.read(ByteChunk.wrap(body), parts.add)
    reader.end()
    parts.found.result()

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
    val reader = new Reader(between)
    val parts = new Parts
    var size = 0L
    for chunk <- request.body.reads do
      size += chunk.size
      if size > most then throw new HttpException(s"A body of more than $most bytes", 413)
      reader.read(chunk, parts.add)
    reader.end()
    parts.found.result()

  /** Something to put between `parts`, that is in none of them. */
  def boundaryFor(parts: Seq[MultipartPart]): String =
    val random = new java.util.Random()
    var chosen = ""
    while chosen.isEmpty || parts.exists(part => find(ByteChunk.wrap(part.body), chosen.getBytes(ISO_8859_1)) >= 0) do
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
