package gears.async.http

import gears.async.Async
import gears.async.Semaphore
import gears.async.Uses
import gears.async.streams.ByteSource
import gears.async.streams.BufferBytes
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.Connection
import gears.async.streams.Scope.{Opening, Resource}

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.TimeoutException
import scala.concurrent.duration.*

import language.experimental.captureChecking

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
  * Messages are sent in one piece each. One that arrives in pieces is put together, up to `maxMessage` bytes; one
  * longer than that ends the socket.
  *
  * Messages are compressed (`permessage-deflate`, RFC 7692) where both ends agreed to as the socket was opened, which
  * each does only if asked (`compress`). `maxMessage` is then of a message as it was before it was compressed.
  */
final class WebSocket private[http] (
    connection: Connection^,
    client: Boolean,
    val protocol: Option[String],
    maxMessage: Int,
    inflater: Compressed.Windowed^, // what reads the messages received that are compressed: the reader's
    deflate: WebSocket.Deflate | Null = null
)(using Opening^)
    extends Resource:
  import WebSocket.*

  // What has come of the connection and is not yet a whole frame: the reader's.
  private var held = Bytes.empty
  // The frame whose payload is coming, once enough of that has, and how much of it is there: nothing is held meanwhile.
  private var coming: Frame | Null = null
  private var came = 0
  private var mask = Bytes.empty // that frame's, if it is masked

  private val writing = Semaphore(1) // one frame at a time, whoever writes it
  private val masks = new java.util.Random()
  @volatile private var closeSent = false
  @volatile private var peerClose: Option[(Int, String)] = None

  // What compresses the messages sent, the writer's: made when first needed, and anew for each message where the window
  // is not kept from one to the next.
  private var deflater: Zlib.Coder | Null = null
  private var squeezed = false // the message being received is compressed
  // Held for the length of a call of the one and of the other, which waits for nothing of the connection's: so what
  // frees them waits for no more than that.
  private val deflating = Semaphore(1)
  private val inflating = Semaphore(1)
  private val coders = Uses() // of either

  /** Whether its messages are compressed, as both ends agreed. */
  def compressed: Boolean = deflate != null

  /** Does `body` with `turn`, unless the socket has been released: what would be freed is then not used, nor made. */
  private inline def coding[A](turn: Semaphore)(inline body: A)(using Async^): A =
    turn.withPermit(coders.use(body)(throw new IOException("The socket has been released")))

  /** Closes the socket, if it was not, and frees what compressing holds, once no message is being compressed or read
    * with it, and none is after. The socket's end, on either side. The peer has the time to take the close in that it
    * has for the rest (`writeTimeout`), and one also where it has none, as nothing interrupts this. Where a frame is
    * still being written, by one who goes on after the socket's scope, the peer is not told: how long that takes is not
    * known, and the connection's end ends it.
    */
  def release()(using Ending^, Async^): Unit =
    try
      if connection.writeLimit == null then connection.writeWithin(Notice)
      writing.poll() match
        case Some(turn) =>
          turn.release()
          close()
        case None => closeSent = true
    catch case _: IOException | _: TimeoutException => () // a peer that has gone, or reads nothing, is not told
    finally free()

  private def free()(using Ending^, Async^): Unit =
    coders.close() // neither is being used, nor will be: `inflater` is released next
    val out = deflater
    deflater = null
    if out != null then out.close()

  /** The code and the reason the other end closed with, once it has: 1005 where it gave no code. */
  def closedWith: Option[(Int, String)] = peerClose

  /** Ends the socket for what the other end did, telling it why, and fails. */
  private def refuse(code: Int, why: String)(using Async^): Nothing =
    try close(code, why.take(120)) // what is said here is plain, a byte a letter
    catch case _: IOException => ()
    throw new WebSocketException(why, code)

  /** The frame that what is held begins with, taken from it and unmasked: `null` where it has not all come. What is not
    * a frame the other end may send ends the socket, as soon as enough of it has come to tell.
    */
  private def parsed()(using Async^): Frame | Null =
    val begun = coming
    if begun != null then
      if came < begun.payload.length then null
      else
        coming = null
        if mask.nonEmpty then unmask(begun.payload, mask, 0)
        begun
    else if held.size < 2 then null
    else
      val first = held(0) & 0xff
      val second = held(1) & 0xff
      val last = (first & 0x80) != 0
      val kind = first & 0x0f
      // The first of the three spare bits says that a message is compressed, on the frame that begins it.
      val marked = (first & 0x40) != 0
      if (first & 0x30) != 0 || (marked && (deflate == null || (kind != Text && kind != Binary))) then
        refuse(1002, "A frame with bits set that nothing here gives a meaning to")
      val masked = (second & 0x80) != 0
      // A client masks what it sends, and a server does not: either is told by what the other must do.
      if masked == client then refuse(1002, if client then "A server's frame is masked" else "A client's frame is not")
      val short = second & 0x7f
      val extended = if short == 126 then 2 else if short == 127 then 8 else 0
      val head = 2 + extended + (if masked then 4 else 0)
      if held.size < head then null
      else
        var length = short.toLong
        if extended != 0 then
          if held(2) < 0 && extended == 8 then refuse(1002, "A frame of a length that is not one")
          length = 0L
          var i = 0
          while i < extended do
            length = (length << 8) | (held(2 + i) & 0xffL)
            i += 1
        if kind >= 8 && (length > 125 || !last) then refuse(1002, "A control frame that is long, or in pieces")
        if length > maxMessage then refuse(1009, s"A frame of $length bytes, where $maxMessage is the most")
        if held.size < head + length then
          // The rest is put where it is to be as it comes (`more`). Not before some has: a length alone is no reason to
          // set as much aside.
          if (held.size - head) * AheadOfWhole >= length then
            val payload = new Array[Byte](length.toInt)
            held.drop(head).copyToArray(payload)
            came = held.size - head
            mask = if masked then held.splitAt(head)._1.drop(head - 4) else Bytes.empty
            held = Bytes.empty
            coming = new Frame(last, kind, payload, marked)
          null
        else
          val (frame, rest) = held.splitAt(head + length.toInt)
          val payload = frame.drop(head).toArray
          if masked then unmask(payload, frame, head - 4)
          held = rest
          new Frame(last, kind, payload, marked)

  // In place, by the four bytes of `from` that are at `at`.
  private def unmask(payload: Array[Byte], from: Bytes, at: Int): Unit =
    xor(payload, 0, payload, 0, payload.length, from(at), from(at + 1), from(at + 2), from(at + 3))

  /** Reads once more, for `parsed`: whether there was more. */
  private def more()(using Async^): Boolean =
    val begun = coming
    if begun == null then
      val chunk = connection.readOrNull()
      if chunk != null then held = held ++ chunk
      chunk != null
    else
      connection.readBuffer: bytes =>
        val count = math.min(bytes.remaining, begun.payload.length - came)
        BufferBytes.get(bytes, begun.payload, came, count)
        came += count
        if bytes.hasRemaining then held = Bytes.fromBuffer(bytes)

  // What has come ends where a frame does, or the connection was cut short.
  private def between(): Unit =
    if held.nonEmpty || coming != null then
      throw new WebSocketException("The connection ended within a frame", 1006)

  /** The next frame, read from the connection: `null` if the connection ended where a frame would begin. */
  private def frame()(using Async^): Frame | Null =
    var next = parsed()
    while next == null && more() do next = parsed()
    if next == null then between()
    next

  /** The frames received, as they come: what the connection reads, cut into frames, each unmasked and as it was sent
    * otherwise, a message that came in pieces in its pieces and one that is compressed compressed. Nothing is answered
    * or put together here, which `messages` does of these: it is for whoever is to see the frames themselves, in place
    * of receiving messages.
    */
  def frames: Stream[Frame]^{this} = Stream.withEmitter[Frame] { emit =>
    def whole()(using Async^): Unit =
      var next = parsed()
      while next != null do
        emit(next)
        next = parsed()
    whole()
    while more() do whole()
    between()
  }

  /** `payload` compressed, as a message's is: flushed, and without the four bytes every flush ends with. The writer's,
    * in the order the messages are sent.
    */
  private def squeeze(payload: Array[Byte])(using Async^): Array[Byte] = coding(deflating):
    var coder = deflater
    if coder != null && !deflate.nn.keepsSending then
      coder.close()
      coder = null
    if coder == null then
      coder = Zlib.deflater(deflate.nn.bits)
      deflater = coder
    val made = coder(ByteBuffer.wrap(payload))
    made.take(math.max(0, made.size - 4)).toArray

  /** A message's `payload` as it was before it was compressed, which is `maxMessage` bytes at most. */
  private def unsqueeze(payload: Array[Byte])(using Async^): Array[Byte] =
    coding(inflating):
      if !deflate.nn.keepsReceiving then inflater.reset()
    var out = Bytes.empty
    def slice(bytes: Array[Byte], from: Int, count: Int): Unit =
      val made =
        try coding(inflating)(inflater.read(ByteBuffer.wrap(bytes, from, count)))
        catch
          case e: IOException =>
            if coders.isEnded then throw e
            refuse(1007, "A message that is not compressed as it says")
      if out.size.toLong + made.size > maxMessage then refuse(1009, s"A message of more than $maxMessage bytes")
      out = out ++ made
    // A slice at a time, so that what a little comes to is seen before much is made of it.
    var at = 0
    while at < payload.length do
      val count = math.min(Slice, payload.length - at)
      slice(payload, at, count)
      at += count
    slice(Flushed, 0, Flushed.length)
    out.toArray

  // Under `writing`: why a frame was not written whole, if one was not.
  private var cut: Throwable | Null = null
  // Under `writing`: the close has been written, or its writing begun.
  private var ended = false

  /** Writes one frame, whole: of a message that is compressed first, with `squeezing`. If the write fails or its writer
    * is cancelled, the frame may be cut short, and the window moved on by a message that was not sent: every write
    * after it fails.
    */
  private def write(kind: Int, content: Array[Byte], squeezing: Boolean = false)(using Async^): Unit =
    writing.withPermit:
      if cut != null then throw new IOException("An earlier frame was not written whole: nothing can follow it", cut)
      // Looked at again with the turn, as the socket may have been closed while this waited for it. A ping may still be
      // answered.
      if ended && (kind == Text || kind == Binary) then throw new WebSocketException("The socket was closed", 1000)
      if kind == Close then ended = true
      try
        val payload = if squeezing then squeeze(content) else content
        framed(kind, payload, squeezing)
      catch
        case e: Exception =>
          cut = e
          throw e

  /** Writes one frame. With the turn to write. */
  private def framed(kind: Int, payload: Array[Byte], marked: Boolean)(using Async^): Unit =
    val length = payload.length
    val extended = if length < 126 then 0 else if length < 65536 then 2 else 8
    val masking = if client then 0x80 else 0
    // A client's frame is one array, the payload masked into it; a server's is its few bytes and then the payload
    // as it is.
    val head = 2 + extended + (if client then 4 else 0)
    val bytes = new Array[Byte](if client then head + length else head)
    bytes(0) = (0x80 | (if marked then 0x40 else 0) | kind).toByte
    if extended == 0 then bytes(1) = (masking | length).toByte
    else if extended == 2 then
      bytes(1) = (masking | 126).toByte
      bytes(2) = (length >>> 8).toByte
      bytes(3) = length.toByte
    else
      bytes(1) = (masking | 127).toByte
      var i = 0
      while i < 8 do
        bytes(2 + i) = (length.toLong >>> (8 * (7 - i))).toByte
        i += 1
    if client then
      val mask = masks.nextInt()
      val m0 = (mask >>> 24).toByte
      val m1 = (mask >>> 16).toByte
      val m2 = (mask >>> 8).toByte
      val m3 = mask.toByte
      bytes(head - 4) = m0
      bytes(head - 3) = m1
      bytes(head - 2) = m2
      bytes(head - 1) = m3
      xor(payload, 0, bytes, head, length, m0, m1, m2, m3)
      connection.write(Bytes.wrap(bytes))
    else connection.write(Bytes.wrap(bytes) ++ Bytes.wrap(payload))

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
  private var pieces: Bytes | Null = null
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
      message = taken(next, answerPings)
    message

  /** What a frame that was received comes to: a message, where it is the last of one, a ping or a pong, or `null`,
    * where it is a piece of a message that is not yet whole, or the other end's close, which is answered here.
    */
  private def taken(frame: Frame, answerPings: Boolean)(using Async^): WebSocketMessage | WebSocketControl | Null =
    val payload = frame.payload
    frame.kind match
      case Continuation | Text | Binary =>
        if frame.kind == Continuation then { if pieces == null then refuse(1002, "More of a message that never began") }
        else if pieces != null then refuse(1002, "A message begun within another")
        else
          kind = frame.kind
          squeezed = frame.compressed
        if frame.last && pieces == null then whole(kind, payload)
        else
          val so = if pieces == null then Bytes.empty else pieces.nn
          if so.size.toLong + payload.length > maxMessage then refuse(1009, s"A message of more than $maxMessage bytes")
          pieces = so ++ Bytes.wrap(payload)
          if !frame.last then null
          else
            val all = pieces.nn
            pieces = null
            whole(kind, all.toArray)
      case Ping =>
        if answerPings then write(Pong, payload)
        WebSocketControl.Ping(payload)
      case Pong  => WebSocketControl.Pong(payload)
      case Close =>
        if payload.length == 1 then refuse(1002, "A close with half a code")
        val code = if payload.isEmpty then 1005 else ((payload(0) & 0xff) << 8) | (payload(1) & 0xff)
        val reason = if payload.length > 2 then text(payload.drop(2)) else ""
        peerClose = Some((code, reason))
        // Answered in kind, with its code and its reason, unless this end closed first and this is the answer.
        try close(if payload.isEmpty then 1000 else code, reason)
        catch case _: IOException => ()
        null
      case other => refuse(1002, s"A frame of a kind that is not known: $other")

  private def whole(kind: Int, received: Array[Byte])(using Async^): WebSocketMessage =
    val payload = if squeezed then unsqueeze(received) else received
    squeezed = false
    if kind == Text then WebSocketMessage.Text(text(payload)) else WebSocketMessage.Binary(payload)

  /** The messages received, until the other end closes the socket: the frames, each taken for what it is, pings
    * answered and pongs passed over, to the other end's close. A connection that ends without one fails it.
    */
  def messages: Stream[WebSocketMessage]^{this} =
    val received = frames
      .map(frame => taken(frame, answerPings = true))
      .takeWhile(_ => peerClose.isEmpty)
      .filter(_.isInstanceOf[WebSocketMessage])
      .map(_.asInstanceOf[WebSocketMessage])
    received ++ Stream.evalSink {
      if peerClose.isEmpty then
        throw new WebSocketException("The connection ended, and the socket was not closed", 1006)
    }

  /** Sends `message`, whole. After the socket was closed from this end, it fails. */
  def send(message: WebSocketMessage)(using Async^): Unit =
    if closeSent then throw new WebSocketException("The socket was closed", 1000)
    message match
      case WebSocketMessage.Text(text)    => sending(Text, text.getBytes(UTF_8))
      case WebSocketMessage.Binary(bytes) => sending(Binary, bytes)

  /** A message is compressed where that was agreed, unless it is too short to be worth it. */
  private def sending(kind: Int, payload: Array[Byte])(using Async^): Unit =
    write(kind, payload, squeezing = deflate != null && payload.length >= Smallest)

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

  /** A frame as it was received, unmasked: whether it is the `last` of its message, its `kind` as the protocol numbers
    * them (0 more of a message, 1 text, 2 bytes, 8 a close, 9 a ping, 10 a pong), what it carries, and whether it
    * begins a message that is `compressed`.
    */
  final class Frame private[http] (val last: Boolean, val kind: Int, val payload: Array[Byte], val compressed: Boolean)

  /** The `length` bytes of `from` at `at`, each with its byte of the mask, put in `into` at `to`: four at a time. */
  private def xor(
      from: Array[Byte],
      at: Int,
      into: Array[Byte],
      to: Int,
      length: Int,
      m0: Byte,
      m1: Byte,
      m2: Byte,
      m3: Byte
  ): Unit =
    var i = 0
    val whole = length & ~3
    while i < whole do
      into(to + i) = (from(at + i) ^ m0).toByte
      into(to + i + 1) = (from(at + i + 1) ^ m1).toByte
      into(to + i + 2) = (from(at + i + 2) ^ m2).toByte
      into(to + i + 3) = (from(at + i + 3) ^ m3).toByte
      i += 4
    if i < length then into(to + i) = (from(at + i) ^ m0).toByte
    if i + 1 < length then into(to + i + 1) = (from(at + i + 1) ^ m1).toByte
    if i + 2 < length then into(to + i + 2) = (from(at + i + 2) ^ m2).toByte

  private inline val Continuation = 0
  private inline val Text = 1
  private inline val Binary = 2
  private inline val Close = 8
  private inline val Ping = 9
  private inline val Pong = 10

  /** A message shorter than this is sent as it is, where messages are compressed. */
  private inline val Smallest = 64

  /** How much of a compressed message is read at a time. */
  private inline val Slice = 4096

  /** How many times as much as has come of a frame may be set aside for it. */
  private inline val AheadOfWhole = 8L

  /** What every flush ends with, which a compressed message is sent without. */
  private val Flushed = Array[Byte](0, 0, 0xff.toByte, 0xff.toByte)

  // How long a peer has to take in that the socket is closed, as it is released, where writes have no time.
  private val Notice = 2.seconds

  private inline val Extension = "permessage-deflate"

  /** What a client offers of compressing: with a window of the server's choosing, where one can be had. */
  private[http] def offer(windows: Boolean): String = Extension + (if windows then "; client_max_window_bits" else "")

  /** What was agreed of compressing: whether this end keeps its window from one message to the next, of those it sends
    * and of those it receives, what the server says of it in its answer, and of how many bits the window is that this
    * end sends over.
    */
  private[http] final class Deflate(
      val keepsSending: Boolean,
      val keepsReceiving: Boolean,
      val answer: String,
      val bits: Int = 15
  )

  /** What a request or an answer says of extensions (`Sec-WebSocket-Extensions`): each with its name and what it is
    * said with, in order.
    */
  private def extensions(headers: Seq[Header]): Seq[(String, Seq[(String, Option[String])])] =
    headers
      .filter(_.name.equalsIgnoreCase("Sec-WebSocket-Extensions"))
      .flatMap(_.value.split(','))
      .map(_.trim)
      .filter(_.nonEmpty)
      .map: offer =>
        val parts = offer.split(';').map(_.trim).toSeq
        val said = parts.tail
          .filter(_.nonEmpty)
          .map: part =>
            val equals = part.indexOf('=')
            if equals < 0 then (part.toLowerCase, None)
            else
              val value = part.substring(equals + 1).trim
              val bare = if value.length >= 2 && value.startsWith("\"") && value.endsWith("\"") then
                value.substring(1, value.length - 1)
              else value
              (part.substring(0, equals).trim.toLowerCase, Some(bare))
        (parts.head.toLowerCase, said)

  /** A server's answer to what a client offers of compressing: the first offer that can be met, or none. An offer that
    * asks the server for a smaller window is met where one can be had (`windows`, which the JDK has not), of 9 bits to
    * 15: one of 8 is not, as zlib writes none.
    */
  private[http] def agreed(request: HttpRequest[?], windows: Boolean = Zlib.windows): Deflate | Null =
    val met = extensions(request.headers).iterator
      .filter(_(0) == Extension)
      .flatMap: (_, said) =>
        val names = said.map(_(0))
        val known = said.forall:
          case ("server_no_context_takeover" | "client_no_context_takeover", None) => true
          case ("client_max_window_bits", None)                                    => true
          case ("client_max_window_bits", Some(bits)) => bits.toIntOption.exists(b => b >= 8 && b <= 15)
          case ("server_max_window_bits", Some(bits)) =>
            bits.toIntOption.exists(b => b == 15 || (windows && b >= 9 && b < 15))
          case _ => false
        if !known || names.distinct.length != names.length then None
        else
          val serverResets = names.contains("server_no_context_takeover")
          val clientResets = names.contains("client_no_context_takeover")
          val bits = said.collectFirst { case ("server_max_window_bits", Some(bits)) => bits.toInt }.getOrElse(15)
          val answer = Extension + (if serverResets then "; server_no_context_takeover" else "") +
            (if clientResets then "; client_no_context_takeover" else "") +
            (if bits < 15 then s"; server_max_window_bits=$bits" else "")
          Some(new Deflate(keepsSending = !serverResets, keepsReceiving = !clientResets, answer, bits))
    if met.hasNext then met.next() else null

  /** What a server's answer says of compressing, to a client that offered it: none, or what it agreed to. An answer of
    * anything that was not offered fails. A window for the client is offered where one can be had (`windows`), and what
    * the server then says it is to be is what it is, of 9 bits to 15.
    */
  private[http] def answered(head: ResponseHead, offered: Boolean, windows: Boolean = Zlib.windows): Deflate | Null =
    def fail(what: String): Nothing =
      throw new HttpException(s"A web socket with an extension that was not asked for: `$what`", 502)
    extensions(head.headers) match
      case Seq()                             => null
      case Seq((Extension, said)) if offered =>
        val names = said.map(_(0))
        said.foreach:
          case ("server_no_context_takeover" | "client_no_context_takeover", None)                       => ()
          case ("server_max_window_bits", Some(bits)) if bits.toIntOption.exists(b => b >= 8 && b <= 15) => ()
          case ("client_max_window_bits", Some(bits)) if windows && bits.toIntOption.exists(b => b >= 9 && b <= 15) =>
            ()
          case (name, _) => fail(name)
        if names.distinct.length != names.length then fail(Extension)
        new Deflate(
          keepsSending = !names.contains("client_no_context_takeover"),
          keepsReceiving = !names.contains("server_no_context_takeover"),
          Extension,
          said.collectFirst { case ("client_max_window_bits", Some(bits)) => bits.toInt }.getOrElse(15)
        )
      case other => fail(other.head(0))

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
    *
    * With `compress`, messages are compressed if the client offers to (`permessage-deflate`): which costs each socket
    * the memory of two windows, some 300 KiB, for as long as it is open.
    */
  def accept[C^](
      request: HttpRequest[?],
      protocols: Seq[String] = Nil,
      maxMessage: Int = MaxMessage,
      compress: Boolean = false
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
      val deflate = if compress then agreed(request) else null
      val headers = Seq(Header("Upgrade", "websocket")) ++
        (if keyed then Seq(Header("Sec-WebSocket-Accept", acceptKey(key.get))) else Nil) ++
        protocol.map(Header("Sec-WebSocket-Protocol", _)) ++
        (if deflate == null then Nil else Seq(Header("Sec-WebSocket-Extensions", deflate.answer)))
      HttpResponse(
        101,
        headers,
        HttpBody.Upgrade { (connection, async) =>
          def served()(using Async^): Unit = Scope:
            val socket = Scope.open[{connection}]:
              new WebSocket(connection, client = false, protocol, maxMessage, Compressed.windowed(), deflate)
            try serve(socket)
            finally
              // Here, and not left to the scope, whose releases are not cut short: a server that is stopped does not
              // wait for a client that reads nothing.
              try socket.close()
              catch case _: IOException => ()
          served()(using async)
        }
      )

  /** Opens a web socket to `url` (`ws://host:port/path`, or `wss://` for one over a secured connection), through
    * `client`, for as long as the scope: at its end the socket is closed, if it was not, and then the connection.
    * `protocols` are those the client would speak, of which the server picks one or none (`protocol`), and `headers`
    * are sent with the request. A server that does not agree fails it, with an `HttpException` of the status it
    * answered. With `compress`, the client offers to compress messages, which the server may agree to (`compressed`).
    */
  def connect(
      client: HttpClient^,
      url: String,
      protocols: Seq[String] = Nil,
      headers: Seq[Header] = Nil,
      maxMessage: Int = MaxMessage,
      compress: Boolean = false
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
      (if protocols.isEmpty then Nil else Seq(Header("Sec-WebSocket-Protocol", protocols.mkString(", ")))) ++
      (if compress then Seq(Header("Sec-WebSocket-Extensions", offer(Zlib.windows))) else Nil)
    // The key is sent where the connection itself is to be the socket's, and nowhere else.
    val upgraded = client.upgrade(
      HttpRequest("GET", scheme, authority, target, asking, HttpBody.Empty),
      "websocket",
      Seq(Header("Sec-WebSocket-Key", key))
    )
    val head = upgraded.head
    val connection: Connection^{upgraded} = upgraded.connection
    if head.status != 101 then
      throw new HttpException(s"A web socket was asked for, and the answer was ${head.status}", head.status)
    if !upgraded.stream && !head.header("Sec-WebSocket-Accept").exists(_.trim == acceptKey(key)) then
      throw new HttpException("A web socket was asked for, and the answer is not to what was asked", 502)
    val protocol = head.header("Sec-WebSocket-Protocol").map(_.trim).filter(_.nonEmpty)
    if protocol.exists(p => !protocols.contains(p)) then
      throw new HttpException(s"A web socket of a protocol that was not asked for: `${protocol.get}`", 502)
    val deflate = answered(head, compress)
    Scope.open[{upgraded}]:
      new WebSocket(connection, client = true, protocol, maxMessage, Compressed.windowed(), deflate)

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
