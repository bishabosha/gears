package gears.async.http

import gears.async.Async
import gears.async.streams.ByteChunk
import gears.async.streams.ByteReader
import gears.async.streams.ByteSink
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Text
import gears.async.streams.net.Connection

import java.io.IOException
import java.nio.charset.StandardCharsets

import language.experimental.captureChecking

/** What a peer sent that is not HTTP, or more of it than is taken: a head that is malformed or too long, a body cut
  * short. `status` is what a server answers a client with for it.
  */
final class HttpException(message: String, val status: Int = 400) extends IOException(message)

/** A header of a message: its name, which is told from another whatever its case, and its value. */
final case class Header(name: String, value: String)

/** The head of a request: its method, what it asks for as the client wrote it, and its headers in their order. */
final case class RequestHead(method: String, target: String, headers: Seq[Header], version: String = "HTTP/1.1"):
  def header(name: String): Option[String] = Http1.header(headers, name)

/** The head of a response: its status and its headers in their order. */
final case class ResponseHead(status: Int, headers: Seq[Header], version: String = "HTTP/1.1"):
  def header(name: String): Option[String] = Http1.header(headers, name)

/** HTTP/1.1 over one connection, for either end of it: heads read and written, and bodies as byte sources and sinks,
  * framed by their length or in chunks as the headers say. One message is read at a time, and one written: a body is
  * read to its end, or passed over (`skipBody`), before the next head is read.
  *
  * A head is of `maxHead` bytes at most, and one that is longer fails the read with an `HttpException`.
  */
final class Http1(connection: Connection^, maxHead: Int = 64 * 1024, already: Chunk[Byte] = Chunk.empty):
  import Http1.*

  // What was read from the connection and not yet taken: it begins with `already`, which was read from the connection
  // before this was made of it.
  private val reader = ByteReader(connection, already)
  // The body being read, if one is, until it is at its end.
  private var reading: (Body^{this}) | Null = null

  /** How many bytes the connection has been read for, so far. */
  private[http] def bytesReceived: Long = reader.received

  /** Whether the connection was read to its end: nothing more is to be had of it. */
  private[http] def connectionEnded: Boolean = reader.atEnd

  /** Waits for the client to send more, or to end, while nothing of a request is being read: whether it ended. What it
    * sent instead is held for the request it is of, and with something held already this does not wait.
    */
  private[http] def gone()(using Async^): Boolean = reader.available == 0 && !reader.fill()

  /** The next line, without its end, or `null` if the connection ended before any of it. A line ends with CR LF, or
    * with LF alone, as some write them. `budget` is how many bytes of the head may still be read.
    */
  // Whether the line last read ended with LF alone: which a head may, and a chunk may not.
  private var bare = false

  private def line(budget: Int)(using Async^): String | Null =
    var found = reader.indexOf('\n')
    while found < 0 do
      val scanned = reader.available
      if scanned > budget then throw new HttpException("The head is too long", TooLong)
      if !reader.fill() then
        if scanned == 0 then return null
        else throw new HttpException("The connection ended within a head")
      found = reader.indexOf('\n', scanned)
    val end = if found > 0 && reader(found - 1) == '\r' then found - 1 else found
    bare = end == found
    val text = Text.decode(reader.take(end), StandardCharsets.ISO_8859_1)
    reader.skip(found + 1 - end)
    text

  /** The headers that follow a first line, to the empty line that ends the head. */
  private def headers(first: Int)(using Async^): Seq[Header] = new Headers(first).all()

  /** Headers as they are read: with those there were so far, where a read of the next had nothing in time. */
  private final class Headers(first: Int):
    private val read = Seq.newBuilder[Header]
    private var taken = first
    private var more = true
    def all()(using Async^): Seq[Header] =
      while more do next()
      read.result()

    private def next()(using Async^): Unit =
      val text = line(maxHead - taken)
      if text == null then throw new HttpException("The connection ended within a head")
      taken += text.length + 2
      if taken > maxHead then throw new HttpException("The head is too long", TooLong)
      if text.isEmpty then more = false
      else
        val colon = text.indexOf(':')
        // No name, a space before the colon, or a line that goes on from the one before: each has been read two
        // ways by two servers, and is refused.
        if colon <= 0 || !token(text, 0, colon) then throw new HttpException(s"Not a header: `${shown(text)}`")
        val value = text.substring(colon + 1).trim
        // A value with a control character in it, as a CR that ends no line or a zero: refused, as over HTTP/2.
        if value.exists(c => (c < ' ' && c != '\t') || c == 127) then
          throw new HttpException(s"Not a header: `${shown(text)}`")
        read += Header(text.substring(0, colon), value)

  /** The head of the next request, or `null` if the client ended the connection where one would begin. */
  def readRequestHead()(using Async^): RequestHead | Null =
    skipBody()
    var first = line(maxHead)
    // An empty line before a request is passed over, as some clients end a body with one.
    if first != null && first.isEmpty then first = line(maxHead)
    if first == null then null
    else
      val parts = first.split(' ')
      if parts.length != 3 || !token(parts(0), 0, parts(0).length) || parts(1).isEmpty then
        throw new HttpException(s"Not a request: `${shown(first)}`")
      if parts(2) != "HTTP/1.1" && parts(2) != "HTTP/1.0" then
        throw new HttpException(s"Not a version of HTTP that is spoken: `${shown(parts(2))}`", NotSpoken)
      if parts(1).exists(c => c < '!' || c == 127) then throw new HttpException(s"Not a request: `${shown(first)}`")
      val read = headers(first.length + 2)
      // HTTP/1.1 requires exactly one Host; HTTP/1.0 had none, and more than one is refused of either.
      val hosts = read.count(_.name.equalsIgnoreCase("Host"))
      if hosts > 1 || (hosts == 0 && parts(2) == "HTTP/1.1") then
        throw new HttpException(if hosts == 0 then "A request with no Host" else "A request with more than one Host")
      // A target that is a whole URL (absolute-form, as sent to a proxy): its authority is the host, whatever the
      // Host header said, and the rest of it is the target.
      val scheme = parts(1).indexOf("://")
      val start = parts(1).substring(0, math.max(scheme, 0)).toLowerCase
      if scheme < 0 || (start != "http" && start != "https") then RequestHead(parts(0), parts(1), read, parts(2))
      else
        val rest = parts(1).substring(scheme + 3)
        val end = rest.indexWhere(c => c == '/' || c == '?')
        val authority = if end < 0 then rest else rest.substring(0, end)
        if authority.isEmpty || authority.contains('@') then
          throw new HttpException(s"Not a request: `${shown(first)}`")
        val after = if end < 0 then "" else rest.substring(end)
        val target = if after.startsWith("/") then after else "/" + after
        val host = Header("Host", authority)
        val others = read.filterNot(_.name.equalsIgnoreCase("Host"))
        RequestHead(parts(0), target, host +: others, parts(2))

  /** The head of the next response. */
  def readResponseHead()(using Async^): ResponseHead =
    skipBody()
    val first = line(maxHead)
    if first == null then throw new HttpException("The connection ended before a response")
    // The version, the status, and a reason that is not looked at.
    val wellFormed = first.length >= 12 && first.startsWith("HTTP/1.") && first.charAt(8) == ' ' &&
      first.substring(9, 12).forall(_.isDigit) && (first.length == 12 || first.charAt(12) == ' ')
    if !wellFormed then throw new HttpException(s"Not a response: `${shown(first)}`")
    ResponseHead(first.substring(9, 12).toInt, headers(first.length + 2), first.substring(0, 8))

  /** The body of the request whose head was just read: its bytes, to its end. */
  def requestBody(head: RequestHead): ReceivedBody^{this} =
    framed(head.headers) match
      case Framing.Chunked   => body(new ChunkedBody)
      case Framing.Length(n) => if n == 0 then Empty else body(new FixedBody(n))
      case Framing.None      => Empty

  /** The body of the response whose head was just read, which answers a request of `method`. One that says neither its
    * length nor that it is in chunks goes on until the server ends the connection.
    */
  def responseBody(method: String, head: ResponseHead): ReceivedBody^{this} =
    val code = head.status
    if method == "HEAD" || code < 200 || code == 204 || code == 304 then Empty
    else
      framed(head.headers) match
        case Framing.Chunked   => body(new ChunkedBody)
        case Framing.Length(n) => if n == 0 then Empty else body(new FixedBody(n))
        case Framing.None      => body(new RestBody)

  private def body(next: Body^{this}): ReceivedBody^{this} =
    reading = next
    next

  /** Reads what is left of the body being read, if one is, and drops it: the next head follows it. */
  def skipBody()(using Async^): Unit =
    val body = reading
    if body != null then
      while body.readOrNull() != null do ()
      reading = null

  /** Whether a body is still being read: one that was not read to its end. */
  def bodyUnread: Boolean =
    val body = reading
    body != null && !body.atEnd

  private sealed trait Body extends ReceivedBody:
    def trailers: Seq[Header] = Nil

    /** Whether all of it has been taken, though its end may not have been read yet. */
    def atEnd: Boolean = false

  /** A body of a length that its head said. */
  private final class FixedBody(length: Long) extends Body:
    private var left = length
    override def atEnd: Boolean = left == 0
    def readOrNull()(using Async^): Chunk[Byte] | Null =
      if left == 0 then
        if reading eq this then reading = null
        null
      else
        val bytes = reader.readOrNull(left)
        if bytes == null then throw new HttpException("The connection ended within a body")
        left -= bytes.size
        bytes

  /** A body that goes on until the connection ends. */
  private final class RestBody extends Body:
    def readOrNull()(using Async^): Chunk[Byte] | Null =
      val bytes = reader.readOrNull()
      if bytes == null && (reading eq this) then reading = null
      bytes

  /** A body in chunks, each after its length, to a chunk of no length and what trails it. Each part of that is taken
    * whole or not at all, and where it is in them is kept: a read that had nothing in time, or was cancelled, may be
    * made again.
    */
  private final class ChunkedBody extends Body:
    private var left = 0L // of the chunk being read
    private var ended = false
    private var within = false // a chunk's bytes, or the end of the line after them, are next
    private var after: (Headers^{Http1.this}) | Null = null // what trails it, once that is what is being read
    private var trailing = Seq.empty[Header]
    override def trailers: Seq[Header] = trailing

    private def size()(using Async^): Long =
      val text = line(maxHead)
      if text == null then throw new HttpException("The connection ended within a body")
      // What follows a semicolon is an extension, and none is known here. Spaces and tabs may come before it, and
      // nothing else may come before or after the digits: a length read two ways by two servers is a body that one of
      // them ends early.
      val before = if text.indexOf(';') < 0 then text else text.substring(0, text.indexOf(';'))
      val digits = before.reverse.dropWhile(c => c == ' ' || c == '\t').reverse
      if bare || digits.isEmpty || digits.length > 15 || !digits.forall(c => Character.digit(c, 16) >= 0) then
        throw new HttpException(s"Not the length of a chunk: `${shown(text)}`")
      java.lang.Long.parseLong(digits, 16)

    def readOrNull()(using Async^): Chunk[Byte] | Null =
      if ended then null
      else
        if left == 0 && after == null then
          // Each chunk's bytes are followed by the end of a line, before the next one's length.
          if within then
            val end = line(2)
            if end == null || end.nonEmpty || bare then throw new HttpException("A chunk did not end where it said")
            within = false
          left = size()
          if left == 0 then after = new Headers(0) else within = true
        if after != null then
          // What trails the last chunk is headers, to an empty line: but for what only a head may say.
          trailing = after.nn.all().filterNot(header => HttpServer.Own.exists(header.name.equalsIgnoreCase))
          ended = true
          if reading eq this then reading = null
          null
        else
          val bytes = reader.readOrNull(left)
          if bytes == null then throw new HttpException("The connection ended within a body")
          left -= bytes.size
          bytes

  // A head that is held to be written with what follows it, which is the first of its body: one write, where two
  // would have the peer woken twice.
  private var ahead: Chunk[Byte] = Chunk.empty

  /** Writes `bytes`, after the head that was held for them, if one was. */
  private def send(bytes: Chunk[Byte])(using Async^): Unit =
    val first = ahead
    if first.isEmpty then connection.write(bytes)
    else
      ahead = Chunk.empty
      connection.write(first ++ bytes)

  private def write(text: StringBuilder, held: Boolean)(using Async^): Unit =
    val bytes = ByteChunk.wrap(text.toString.getBytes(StandardCharsets.ISO_8859_1))
    if held then ahead = ahead ++ bytes else send(bytes)

  private def put(text: StringBuilder, headers: Seq[Header]): Unit = Http1.put(text, headers)

  /** The connection, for another protocol to be spoken over it once HTTP has agreed to: what it reads begins with
    * whatever was read from the connection after the last head and not taken. Nothing more is to be asked of this.
    */
  private[http] def upgraded(): Connection^{this} = new Connection:
    def readOrNull()(using Async^): Chunk[Byte] | Null = reader.readOrNull()
    def write(bytes: Chunk[Byte])(using Async^): Unit = connection.write(bytes)
    def endOfOutput()(using Async^): Unit = connection.endOfOutput()
    def abandon(): Unit = connection.abandon()
    def reset(): Unit = connection.reset()
    def localAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = connection.localAddress
    def peerAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = connection.peerAddress
    def readWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = connection.readWithin(limit)
    def readUntil(nanoTime: Long): Unit = connection.readUntil(nanoTime)

    def writeWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit =
      connection.writeWithin(limit)

    override private[async] def writeLimit: scala.concurrent.duration.FiniteDuration | Null = connection.writeLimit

  /** Writes the head of a request. With `held`, it is written with the first of the body that follows it, or the body's
    * end: for a body that is at hand, which the head then need not go ahead of.
    */
  def writeRequestHead(head: RequestHead, held: Boolean = false)(using Async^): Unit =
    if head.target.isEmpty || head.target.exists(c => c <= ' ' || c == 127) then
      throw new IllegalArgumentException(s"Not what a request can ask for: `${shown(head.target)}`")
    val text = new StringBuilder(256)
    text.append(head.method).append(' ').append(head.target).append(" HTTP/1.1\r\n")
    put(text, head.headers)
    write(text, held)

  /** Writes the head of a response: with `held`, as a request's is. */
  def writeResponseHead(head: ResponseHead, held: Boolean = false)(using Async^): Unit =
    val text = new StringBuilder(256)
    // The reason is for a reader of the bytes, and is left empty.
    text.append("HTTP/1.1 ").append(head.status).append(" \r\n")
    put(text, head.headers)
    write(text, held)

  /** Where a body is written: of the `length` its head said, or, with none, in chunks, for a head that said
    * `Transfer-Encoding: chunked`. With `framed` false and no length the bytes are written as they are, for a body that
    * the connection's end ends.
    */
  private final class BodySink(length: Option[Long], framed: Boolean) extends Framed:
    private var written = 0L

    def write(bytes: Chunk[Byte])(using Async^): Unit =
      if bytes.nonEmpty then
        written += bytes.size
        length match
          case Some(length) =>
            if written > length then throw new IOException(s"A body of $length bytes was given more than that")
            send(bytes)
          case None => send(if framed then chunk(bytes) else bytes)

    private def chunk(bytes: Chunk[Byte]): Chunk[Byte] =
      val size = java.lang.Integer.toHexString(bytes.size) + "\r\n"
      ByteChunk.wrap(size.getBytes(StandardCharsets.ISO_8859_1)) ++ bytes ++ LineEnd

    /** Ends the body: fails if it was to be of a length, and was given less. */
    def end(trailers: Seq[Header] = Nil)(using Async^): Unit = length match
      case Some(length) =>
        if written != length then throw new IOException(s"A body of $length bytes was given $written")
        if ahead.nonEmpty then send(Chunk.empty)
      case None =>
        if framed then
          // What says how the message is framed, or what becomes of the connection, is not for a trailer to say.
          val sent = trailers.filterNot(header => HttpServer.Own.exists(header.name.equalsIgnoreCase))
          if sent.isEmpty then send(LastChunk)
          else
            val text = new StringBuilder(128)
            text.append("0\r\n")
            Http1.put(text, sent)
            send(ByteChunk.wrap(text.toString.getBytes(StandardCharsets.ISO_8859_1)))
        else if ahead.nonEmpty then send(Chunk.empty)

    override def endWith(last: Chunk[Byte], trailers: Seq[Header])(using Async^): Unit =
      // In chunks, with nothing to trail it: the chunk and the one that ends them, as one.
      if length.isEmpty && framed && last.nonEmpty && trailers.isEmpty then
        written += last.size
        send(chunk(last) ++ LastChunk)
      else super.endWith(last, trailers)

  /** Where the body of the message whose head was just written is written. */
  def bodySink(length: Option[Long], framed: Boolean = true): Framed^{this} = new BodySink(length, framed)

  private def copy(source: ByteSource^, sink: Framed^)(using Async^): Unit =
    sink.writes(source.reads).foreachDrop
    sink.end()

  /** Writes a body of the `length` its head said, from `source` to its end: fails if that is not `length` bytes. */
  def writeBody(source: ByteSource^, length: Long)(using Async^): Unit = copy(source, bodySink(Some(length)))

  /** Writes a body in chunks, from `source` to its end: for a head that said `Transfer-Encoding: chunked`. */
  def writeChunkedBody(source: ByteSource^)(using Async^): Unit = copy(source, bodySink(None))

object Http1:

  /** Where a body is written, and said to be at its end. */
  trait Framed extends ByteSink:
    /** Ends the body, with `trailers` after it where they can be sent. */
    def end(trailers: Seq[Header] = Nil)(using Async^): Unit

    /** Writes `last`, and ends the body: as one, where it can be. */
    def endWith(last: Chunk[Byte], trailers: Seq[Header] = Nil)(using Async^): Unit =
      write(last)
      end(trailers)

  /** Whether `headers` can be written: a line's end within a name or a value would begin another header, or another
    * message.
    */
  private[http] def writable(headers: Seq[Header]): Boolean = headers.forall(writable)

  private def writable(header: Header): Boolean =
    token(header.name, 0, header.name.length) && !header.value.exists(c => c == '\r' || c == '\n' || c == 0)

  private def put(text: StringBuilder, headers: Seq[Header]): Unit =
    for header <- headers do
      if !writable(header) then
        throw new IllegalArgumentException(s"Not a header that can be written: `${shown(header.name)}`")
      text.append(header.name).append(": ").append(header.value).append("\r\n")
    text.append("\r\n")

  private inline val TooLong = 431
  private inline val NotSpoken = 505
  private val LineEnd = ByteChunk.wrap("\r\n".getBytes(StandardCharsets.ISO_8859_1))
  private val LastChunk = ByteChunk.wrap("0\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1))

  /** A body of no bytes. */
  val Empty: ReceivedBody = new ReceivedBody:
    def readOrNull()(using Async^): Chunk[Byte] | Null = null
    def trailers: Seq[Header] = Nil

  /** A body that is `bytes`. */
  def bytes(bytes: Array[Byte]): ByteSource = new ByteSource:
    private var read = bytes.isEmpty
    def readOrNull()(using Async^): Chunk[Byte] | Null =
      if read then null
      else
        read = true
        ByteChunk.wrap(bytes)

  /** All of `source`, to its end, as one array: fails with an `HttpException` if that is more than `most` bytes. */
  def all(source: ByteSource^, most: Long = Long.MaxValue)(using Async^): Array[Byte] =
    var whole = Chunk.empty[Byte]
    for bytes <- source.reads do
      if whole.size.toLong + bytes.size > most then throw new HttpException(s"A body of more than $most bytes", 413)
      whole = whole ++ bytes
    whole.toArray

  /** The value of the first header `name`, whatever its case. */
  def header(headers: Seq[Header], name: String): Option[String] =
    headers.collectFirst { case header if header.name.equalsIgnoreCase(name) => header.value }

  /** How a message says its body is framed. */
  enum Framing:
    case None
    case Chunked
    case Length(bytes: Long)

  /** How the message of `headers` frames its body. One that says both a length and chunks is refused, as is one whose
    * lengths differ: two readers that took a different one of them would disagree on where the next message begins.
    */
  def framed(headers: Seq[Header]): Framing =
    val codings = headers
      .filter(_.name.equalsIgnoreCase("Transfer-Encoding"))
      .flatMap(_.value.split(','))
      .map(_.trim.toLowerCase)
      .filter(_.nonEmpty)
    val lengths = headers.filter(_.name.equalsIgnoreCase("Content-Length")).flatMap(_.value.split(',')).map(_.trim)
    if codings.nonEmpty then
      if lengths.nonEmpty then throw new HttpException("A message says both its length and that it is in chunks")
      if codings != Seq("chunked") then
        throw new HttpException(
          s"A transfer coding that is not known: ${codings.mkString(", ")}",
          501
        )
      Framing.Chunked
    else if lengths.isEmpty then Framing.None
    else
      val length = lengths.head
      if length.isEmpty || length.length > 18 || !length.forall(c => c >= '0' && c <= '9') || lengths.exists(
          _ != length
        )
      then throw new HttpException(s"Not the length of a body: `${shown(lengths.mkString(", "))}`")
      Framing.Length(length.toLong)

  /** Whether the connection is kept for another message after the one of `headers`, of `version`: as HTTP/1.1 does
    * unless it says `close`, and HTTP/1.0 only if it says `keep-alive`.
    */
  def keptAlive(version: String, headers: Seq[Header]): Boolean =
    val said = headers.filter(_.name.equalsIgnoreCase("Connection")).flatMap(_.value.split(',')).map(_.trim.toLowerCase)
    if said.contains("close") then false
    else version == "HTTP/1.1" || said.contains("keep-alive")

  /** Whether `text` from `start` to `end` is a token, as a method and a header's name are: letters, digits, and some
    * punctuation, and none of what separates.
    */
  private[http] def token(text: String, start: Int, end: Int): Boolean =
    var index = start
    var all = end > start
    while all && index < end do
      val c = text.charAt(index)
      all =
        (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || "!#$%&'*+-.^_`|~".indexOf(c) >= 0
      index += 1
    all

  /** `text` as an error shows it: no more than a line's worth, and nothing that is not printable. */
  private def shown(text: String): String =
    text.take(80).map(c => if c >= ' ' && c < 127 then c else '?')
