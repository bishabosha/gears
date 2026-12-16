package gears.async.http

import gears.async.Async
import gears.async.Semaphore
import gears.async.streams.ByteChunk
import gears.async.streams.ByteSource
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.Connection

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets.UTF_8

import language.experimental.captureChecking
import caps.unsafe.unsafeAssumePure

/** What is sent over a web socket, whole: text, or bytes. */
enum WebSocketMessage:
  case Text(text: String)
  case Binary(bytes: Array[Byte])

/** What went wrong with a web socket, with the code that says so to the other end (1002 for what is not the protocol,
  * 1007 for text that is not text, 1009 for a message too long, 1006 for a connection that just ended).
  */
/** A ping or a pong, as a socket received it: what whoever asks to see them is given (`WebSocket.receiveAny`). */
enum WebSocketControl:
  case Ping(payload: Array[Byte])
  case Pong(payload: Array[Byte])

final class WebSocketException(message: String, val code: Int) extends IOException(message)

/** A web socket (RFC 6455): messages each way over one connection, for as long as both ends want.
  * {{{
  * // A server's handler agrees to one, and serves it:
  * HttpHandler: incoming => WebSocket.accept(incoming.head) { socket =>
  *   socket.messages.foreach(message => socket.send(message))  // until the client closes
  * }
  *
  * // A client opens one, for as long as its scope:
  * Scope:
  *   val socket = WebSocket.connect(client, "ws://localhost:8080/echo")
  *   socket.sendText("hello")
  *   val answer = socket.receive()
  * }}}
  * Messages may be sent from several futures at once, and each goes out whole. They are received by one at a time. A
  * ping is answered as it is read, which is while a message is being received.
  *
  * Messages are sent in one piece each, and nothing is compressed. One that arrives in pieces is put together, up to
  * `maxMessage` bytes; one longer than that ends the socket.
  */
final class WebSocket private[http] (
    lent: Connection^,
    client: Boolean,
    val protocol: Option[String],
    maxMessage: Int
):
  import WebSocket.*

  // Trusted: the socket is the connection's (`WebSocket^{lent}`), and uses it as its own within.
  private val connection: Connection = unsafeAssumePure(lent)

  // What was read from the connection and not yet taken: between `from` and `until`.
  private var held = new Array[Byte](4096)
  private var from = 0
  private var until = 0

  private val writing = Semaphore(1) // one frame at a time, whoever writes it
  private val masks = new java.util.Random()
  @volatile private var closeSent = false
  @volatile private var peerClose: Option[(Int, String)] = None

  /** The code and the reason the other end closed with, once it has: 1005 where it gave no code. */
  def closedWith: Option[(Int, String)] = peerClose

  /** Makes `count` bytes be held, reading more: whether there were that many before the connection ended. */
  private def fill(count: Int)(using Async^): Boolean =
    if held.length - from < count then
      val room = new Array[Byte](math.max(count, held.length))
      System.arraycopy(held, from, room, 0, until - from)
      until -= from
      from = 0
      held = room
    var open = true
    while open && until - from < count do
      val chunk = connection.readOrNull()
      if chunk == null then open = false
      else
        val size = chunk.size
        if held.length - until < size then
          val room = new Array[Byte](math.max(held.length * 2, until - from + size))
          System.arraycopy(held, from, room, 0, until - from)
          until -= from
          from = 0
          held = room
        chunk.copyToArray(held, until)
        until += size
    until - from >= count

  private def take(count: Int)(using Async^): Array[Byte] =
    if !fill(count) then throw new WebSocketException("The connection ended within a frame", 1006)
    val bytes = java.util.Arrays.copyOfRange(held, from, from + count)
    from += count
    bytes

  /** Ends the socket for what the other end did, telling it why, and fails. */
  private def refuse(code: Int, why: String)(using Async^): Nothing =
    try close(code, why.take(120)) // what is said here is plain, a byte a letter
    catch case _: IOException => ()
    throw new WebSocketException(why, code)

  /** One frame: whether it is the last of its message, what kind it is, and what it carries, unmasked. `null` if the
    * connection ended where a frame would begin.
    */
  private def frame()(using Async^): (Boolean, Int, Array[Byte]) | Null =
    if !fill(2) then
      if until > from then throw new WebSocketException("The connection ended within a frame", 1006)
      null
    else
      val first = held(from) & 0xff
      val second = held(from + 1) & 0xff
      from += 2
      val last = (first & 0x80) != 0
      val kind = first & 0x0f
      if (first & 0x70) != 0 then refuse(1002, "A frame with bits set that nothing here gives a meaning to")
      val masked = (second & 0x80) != 0
      // A client masks what it sends, and a server does not: either is told by what the other must do.
      if masked == client then refuse(1002, if client then "A server's frame is masked" else "A client's frame is not")
      val length: Long = (second & 0x7f) match
        case 126 =>
          val bytes = take(2)
          ((bytes(0) & 0xffL) << 8) | (bytes(1) & 0xffL)
        case 127 =>
          val bytes = take(8)
          if bytes(0) < 0 then refuse(1002, "A frame of a length that is not one")
          bytes.foldLeft(0L)((sum, b) => (sum << 8) | (b & 0xffL))
        case short => short.toLong
      if kind >= 8 && (length > 125 || !last) then refuse(1002, "A control frame that is long, or in pieces")
      if length > maxMessage then refuse(1009, s"A frame of $length bytes, where $maxMessage is the most")
      val mask = if masked then take(4) else null
      val payload = take(length.toInt)
      if mask != null then
        var i = 0
        while i < payload.length do
          payload(i) = (payload(i) ^ mask(i & 3)).toByte
          i += 1
      (last, kind, payload)

  /** Writes one frame, whole. */
  private def write(kind: Int, payload: Array[Byte])(using Async^): Unit =
    val length = payload.length
    val extended = if length < 126 then 0 else if length < 65536 then 2 else 8
    val bytes = new Array[Byte](2 + extended + (if client then 4 else 0) + length)
    bytes(0) = (0x80 | kind).toByte
    val masking = if client then 0x80 else 0
    var at = 2
    if extended == 0 then bytes(1) = (masking | length).toByte
    else if extended == 2 then
      bytes(1) = (masking | 126).toByte
      bytes(2) = (length >>> 8).toByte
      bytes(3) = length.toByte
      at = 4
    else
      bytes(1) = (masking | 127).toByte
      var i = 0
      while i < 8 do
        bytes(2 + i) = (length.toLong >>> (8 * (7 - i))).toByte
        i += 1
      at = 10
    val guard = writing.acquire()
    try
      if client then
        val mask = new Array[Byte](4)
        masks.nextBytes(mask)
        System.arraycopy(mask, 0, bytes, at, 4)
        at += 4
        var i = 0
        while i < length do
          bytes(at + i) = (payload(i) ^ mask(i & 3)).toByte
          i += 1
      else System.arraycopy(payload, 0, bytes, at, length)
      connection.write(ByteChunk.wrap(bytes))
    finally guard.release()

  private def text(bytes: Array[Byte])(using Async^): String =
    val decoder =
      UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT)
    try decoder.decode(ByteBuffer.wrap(bytes)).toString
    catch case _: CharacterCodingException => refuse(1007, "Text that is not UTF-8")

  /** The next message, whole, or `null` once the other end has closed the socket, which is then closed from this end
    * too. A connection that ends without the socket having been closed, and what is not the protocol, fail it with a
    * `WebSocketException`. Pings are answered and pongs passed over as it reads.
    */
  def receive()(using Async^): WebSocketMessage | Null =
    var next = receiveAny()
    while next.isInstanceOf[WebSocketControl] do next = receiveAny()
    next.asInstanceOf[WebSocketMessage | Null]

  // The pieces of the message being put together, and its kind: the reader's.
  private var pieces: java.io.ByteArrayOutputStream | Null = null
  private var kind = 0

  /** As `receive`, but for the pings and pongs, which are given as they come, between messages or within one: for
    * whoever is to see them. A ping is answered here first, unless `answerPings` is false, where it is the caller's to
    * answer (`pong`).
    */
  def receiveAny(answerPings: Boolean = true)(using Async^): WebSocketMessage | WebSocketControl | Null =
    var message: WebSocketMessage | WebSocketControl | Null = null
    while message == null && peerClose.isEmpty do
      val next = frame()
      if next == null then throw new WebSocketException("The connection ended, and the socket was not closed", 1006)
      val (last, opcode, payload) = next
      opcode match
        case Continuation | Text | Binary =>
          if opcode == Continuation then { if pieces == null then refuse(1002, "More of a message that never began") }
          else if pieces != null then refuse(1002, "A message begun within another")
          else kind = opcode
          if last && pieces == null then message = whole(kind, payload)
          else
            val so = if pieces == null then new java.io.ByteArrayOutputStream else pieces.nn
            if so.size.toLong + payload.length > maxMessage then
              refuse(1009, s"A message of more than $maxMessage bytes")
            so.write(payload)
            pieces = so
            if last then
              pieces = null
              message = whole(kind, so.toByteArray)
        case Ping =>
          if answerPings then write(Pong, payload)
          message = WebSocketControl.Ping(payload)
        case Pong  => message = WebSocketControl.Pong(payload)
        case Close =>
          if payload.length == 1 then refuse(1002, "A close with half a code")
          val code = if payload.isEmpty then 1005 else ((payload(0) & 0xff) << 8) | (payload(1) & 0xff)
          val reason = if payload.length > 2 then text(payload.drop(2)) else ""
          peerClose = Some((code, reason))
          // Answered in kind, with its code and its reason, unless this end closed first and this is the answer.
          try close(if payload.isEmpty then 1000 else code, reason)
          catch case _: IOException => ()
        case other => refuse(1002, s"A frame of a kind that is not known: $other")
    message

  private def whole(kind: Int, payload: Array[Byte])(using Async^): WebSocketMessage =
    if kind == Text then WebSocketMessage.Text(text(payload)) else WebSocketMessage.Binary(payload)

  /** The messages received, until the other end closes the socket. */
  def messages: Stream[WebSocketMessage]^{this} = Stream.untilNull(receive())

  /** Sends `message`, whole. After the socket was closed from this end, it fails. */
  def send(message: WebSocketMessage)(using Async^): Unit =
    if closeSent then throw new WebSocketException("The socket was closed", 1000)
    message match
      case WebSocketMessage.Text(text)    => write(Text, text.getBytes(UTF_8))
      case WebSocketMessage.Binary(bytes) => write(Binary, bytes)

  def sendText(text: String)(using Async^): Unit = send(WebSocketMessage.Text(text))

  def sendBinary(bytes: Array[Byte])(using Async^): Unit = send(WebSocketMessage.Binary(bytes))

  /** Asks the other end whether it is there, with up to 125 bytes that it sends back. The answer is read, and passed
    * over, by whoever receives.
    */
  def ping(payload: Array[Byte] = Array.emptyByteArray)(using Async^): Unit =
    require(payload.length <= 125, "A ping carries 125 bytes at most")
    if !closeSent then write(Ping, payload)

  /** Answers a ping with what it carried: for whoever receives without having pings answered (`receiveAny`). */
  def pong(payload: Array[Byte] = Array.emptyByteArray)(using Async^): Unit =
    require(payload.length <= 125, "A pong carries 125 bytes at most")
    if !closeSent then write(Pong, payload)

  /** Closes the socket from this end, with `code` and a `reason` of up to 123 bytes: once, however often it is asked.
    * The other end answers with its own close, which `receive` reads; nothing more is sent after this.
    */
  def close(code: Int = 1000, reason: String = "")(using Async^): Unit =
    val said = reason.getBytes(UTF_8)
    require(said.length <= 123, "The reason for a close is 123 bytes at most")
    val first = synchronized {
      val was = closeSent
      closeSent = true
      !was
    }
    if first then
      val payload = new Array[Byte](2 + said.length)
      payload(0) = (code >>> 8).toByte
      payload(1) = code.toByte
      System.arraycopy(said, 0, payload, 2, said.length)
      write(Close, payload)

object WebSocket:
  private inline val Continuation = 0
  private inline val Text = 1
  private inline val Binary = 2
  private inline val Close = 8
  private inline val Ping = 9
  private inline val Pong = 10

  /** The most bytes of a message that is received, unless told. */
  val MaxMessage: Int = 16 * 1024 * 1024

  private val Guid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

  /** What a server answers a client's key with, to show that it read it as a web socket's. */
  private[http] def acceptKey(key: String): String =
    java.util.Base64.getEncoder.encodeToString(sha1((key + Guid).getBytes("ISO-8859-1")))

  /** Whether `request` asks for a web socket: with `GET` over HTTP/1.1, where the connection becomes it, and with
    * `CONNECT` over HTTP/2, where a stream does (RFC 8441), the protocol asked for being told by `Upgrade` either way.
    */
  def asked(request: HttpRequest[?]): Boolean =
    (request.method == "GET" || request.method == "CONNECT") && request
      .header("Upgrade")
      .exists(_.split(',').exists(_.trim.equalsIgnoreCase("websocket")))

  /** A server's answer to a request for a web socket: it agrees, and `serve` is given the socket once the client has
    * been told, the connection being the socket's from then on, or over HTTP/2 the request's stream, the connection
    * going on with its other requests. When `serve` returns the socket is closed, if it was not, and the connection
    * ended, or the stream.
    *
    * `protocols` are those the server speaks over a web socket, in the order it likes them: the first that the client
    * names too is the socket's, and none where it names none of them. A request that is not for a web socket, or for a
    * version of it other than 13, is answered that it is not (400, 426), and `serve` is not run.
    */
  def accept[C^](
      request: HttpRequest[?],
      protocols: Seq[String] = Nil,
      maxMessage: Int = MaxMessage
  )(serve: (a: Async^) ?->{C} WebSocket^ ->{a, C} Unit): HttpResponse[HttpBody^{C}] =
    // The key is HTTP/1.1's way of showing that the request was read as a web socket's: HTTP/2 has no need of it.
    val keyed = request.method == "GET"
    val key = request.header("Sec-WebSocket-Key").map(_.trim).filter(_.nonEmpty)
    if !asked(request) || (keyed && key.isEmpty) then
      HttpResponse(400, Nil, HttpBody.text("Not a request for a web socket"))
    else if !request.header("Sec-WebSocket-Version").exists(_.trim == "13") then
      HttpResponse(426, Seq(Header("Sec-WebSocket-Version", "13")), HttpBody.text("Web sockets are of version 13 here"))
    else
      val named = request.headers
        .filter(_.name.equalsIgnoreCase("Sec-WebSocket-Protocol"))
        .flatMap(_.value.split(',').map(_.trim))
      val protocol = protocols.find(named.contains)
      val headers = Seq(Header("Upgrade", "websocket")) ++
        (if keyed then Seq(Header("Sec-WebSocket-Accept", acceptKey(key.get))) else Nil) ++
        protocol.map(Header("Sec-WebSocket-Protocol", _))
      HttpResponse(
        101,
        headers,
        HttpBody.Upgrade { (connection, async) =>
          val socket = new WebSocket(connection, client = false, protocol, maxMessage)
          try serve(using async)(socket)
          finally
            try socket.close()(using async)
            catch case _: IOException => ()
        }
      )

  /** Opens a web socket to `url` (`ws://host:port/path`, or `wss://` for one over a secured connection), through
    * `client`, for as long as the scope: at its end the socket is closed, if it was not, and then the connection.
    * `protocols` are those the client would speak, of which the server picks one or none (`protocol`), and `headers`
    * are sent with the request. A server that does not agree fails it, with an `HttpException` of the status it
    * answered.
    */
  def connect(
      client: HttpClient^,
      url: String,
      protocols: Seq[String] = Nil,
      headers: Seq[Header] = Nil,
      maxMessage: Int = MaxMessage
  )(using s: Scope^, a: Async^): WebSocket^{s, client} =
    val colon = url.indexOf("://")
    val scheme = (if colon < 0 then "" else url.substring(0, colon).toLowerCase) match
      case "ws" | "http"   => "http"
      case "wss" | "https" => "https"
      case _               => throw new IllegalArgumentException(s"Not where a web socket is: `$url`")
    val rest = url.substring(colon + 3)
    val slash = rest.indexWhere(c => c == '/' || c == '?')
    val authority = if slash < 0 then rest else rest.substring(0, slash)
    val target = if slash < 0 then "/"
    else if rest.charAt(slash) == '?' then "/" + rest.substring(slash)
    else rest.substring(slash)
    val nonce = new Array[Byte](16)
    new java.util.Random().nextBytes(nonce)
    val key = java.util.Base64.getEncoder.encodeToString(nonce)
    val asking = headers ++ Seq(Header("Sec-WebSocket-Version", "13")) ++
      (if protocols.isEmpty then Nil else Seq(Header("Sec-WebSocket-Protocol", protocols.mkString(", "))))
    // The key is sent where the connection itself is to be the socket's, and nowhere else.
    val upgraded = client.upgrade(
      HttpRequest("GET", scheme, authority, target, asking, HttpBody.Empty),
      "websocket",
      Seq(Header("Sec-WebSocket-Key", key))
    )
    val head = upgraded.head
    val connection = upgraded.connection
    if head.status != 101 then
      throw new HttpException(s"A web socket was asked for, and the answer was ${head.status}", head.status)
    if !upgraded.stream && !head.header("Sec-WebSocket-Accept").exists(_.trim == acceptKey(key)) then
      throw new HttpException("A web socket was asked for, and the answer is not to what was asked", 502)
    val protocol = head.header("Sec-WebSocket-Protocol").map(_.trim).filter(_.nonEmpty)
    if protocol.exists(p => !protocols.contains(p)) then
      throw new HttpException(s"A web socket of a protocol that was not asked for: `${protocol.get}`", 502)
    Scope.bracket(new WebSocket(connection, client = true, protocol, maxMessage)) { socket =>
      try socket.close()
      catch case _: IOException => ()
    }

  /** SHA-1 of `bytes`, which the opening of a web socket is checked with. It is here because not every platform has the
    * JDK's, and is for nothing that has to be kept secret.
    */
  private[http] def sha1(bytes: Array[Byte]): Array[Byte] =
    val padded = new Array[Byte](((bytes.length + 8) / 64 + 1) * 64)
    System.arraycopy(bytes, 0, padded, 0, bytes.length)
    padded(bytes.length) = 0x80.toByte
    val bits = bytes.length.toLong * 8
    var i = 0
    while i < 8 do
      padded(padded.length - 1 - i) = (bits >>> (8 * i)).toByte
      i += 1
    var h0 = 0x67452301
    var h1 = 0xefcdab89
    var h2 = 0x98badcfe
    var h3 = 0x10325476
    var h4 = 0xc3d2e1f0
    val w = new Array[Int](80)
    var block = 0
    while block < padded.length do
      var t = 0
      while t < 16 do
        val at = block + t * 4
        w(t) = ((padded(at) & 0xff) << 24) | ((padded(at + 1) & 0xff) << 16) | ((padded(at + 2) & 0xff) << 8) |
          (padded(at + 3) & 0xff)
        t += 1
      while t < 80 do
        w(t) = Integer.rotateLeft(w(t - 3) ^ w(t - 8) ^ w(t - 14) ^ w(t - 16), 1)
        t += 1
      var a = h0
      var b = h1
      var c = h2
      var d = h3
      var e = h4
      t = 0
      while t < 80 do
        val (f, k) =
          if t < 20 then ((b & c) | (~b & d), 0x5a827999)
          else if t < 40 then (b ^ c ^ d, 0x6ed9eba1)
          else if t < 60 then ((b & c) | (b & d) | (c & d), 0x8f1bbcdc)
          else (b ^ c ^ d, 0xca62c1d6)
        val temp = Integer.rotateLeft(a, 5) + f + e + k + w(t)
        e = d
        d = c
        c = Integer.rotateLeft(b, 30)
        b = a
        a = temp
        t += 1
      h0 += a
      h1 += b
      h2 += c
      h3 += d
      h4 += e
      block += 64
    val out = new Array[Byte](20)
    for (h, n) <- Seq(h0, h1, h2, h3, h4).zipWithIndex do
      out(n * 4) = (h >>> 24).toByte
      out(n * 4 + 1) = (h >>> 16).toByte
      out(n * 4 + 2) = (h >>> 8).toByte
      out(n * 4 + 3) = h.toByte
    out
