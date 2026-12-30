package gears.async.http

import gears.async.streams.ByteSource
import gears.async.streams.Bytes
import gears.async.streams.Stream
import gears.async.streams.Text

import java.nio.charset.StandardCharsets.UTF_8

import language.experimental.captureChecking
import language.experimental.separationChecking

/** One of the events a server sends over a response that stays open (`text/event-stream`): its data, which may be of
  * several lines, the kind of event it is, where the server names one, and the id the server gives it, which a client
  * that connects again says it saw last (`Last-Event-ID`). `retry` is how long, in milliseconds, the server asks a
  * client to wait before it connects again, where the event says.
  */
final case class ServerSentEvent(
    data: String,
    event: Option[String] = None,
    id: Option[String] = None,
    retry: Option[Int] = None
)

/** Events sent by a server over a response that stays open, as browsers' `EventSource` reads them.
  * {{{
  * // A server's handler answers with a stream of them, each written as it is emitted:
  * HttpHandler: incoming => ServerSentEvents.response(Stream.ticks(1.second).map(n => ServerSentEvent(s"tick $n")))
  *
  * // A client reads them off a response, for as long as it wants them:
  * Scope:
  *   ServerSentEvents.events(client.send(request)).take(3).foreach(event => println(event.data))
  * }}}
  */
object ServerSentEvents:

  /** What a response that carries events says it is. */
  val ContentType = "text/event-stream"

  /** A response whose body is `events`, for as long as the stream goes on: it ends when the stream does, or when the
    * client goes away. Its length is not known, so over HTTP/1.1 it is sent in chunks, an event to a chunk.
    */
  def response(events: Stream[ServerSentEvent]^, headers: Seq[Header] = Nil): HttpResponse[HttpBody^{events}] =
    HttpResponse(
      200,
      Seq(Header("Content-Type", ContentType), Header("Cache-Control", "no-cache")) ++ headers,
      HttpBody.Streamed(events.map(encoded))
    )

  /** The events of `response`'s body, as they arrive, until the server ends it. A response that is not one of events,
    * by its status or by what it says its body is, is an `HttpException`.
    */
  def events[C^](response: HttpResponse[ByteSource^{C}]): Stream[ServerSentEvent]^{C} =
    val kind = response.header("Content-Type").map(_.takeWhile(_ != ';').trim.toLowerCase)
    if response.status != 200 then
      throw new HttpException(s"Events were asked for, and the answer was ${response.status}", response.status)
    if !kind.contains(ContentType) then
      throw new HttpException(s"Events were asked for, and the answer is ${kind.getOrElse("of no kind")}", 502)
    decode(response.body.reads)

  /** `event` as the bytes that are sent for it: a line to each line of its data, and an empty line to end it. A line
    * break within what has to be one line, the kind of event and the id, is not sent: what follows it is left out.
    */
  def encoded(event: ServerSentEvent): Bytes =
    val text = new StringBuilder
    def oneLine(value: String): String = value.takeWhile(c => c != '\n' && c != '\r')
    event.event.foreach(kind => text.append("event: ").append(oneLine(kind)).append('\n'))
    event.id.foreach(id => text.append("id: ").append(oneLine(id)).append('\n'))
    event.retry.foreach(millis => text.append("retry: ").append(millis).append('\n'))
    // Split as a reader splits it, so that a carriage return in the data is a line break there as it is here.
    for line <- event.data.split("\r\n|\n|\r", -1) do text.append("data: ").append(line).append('\n')
    text.append('\n')
    Bytes.encode(text.toString, UTF_8)

  /** The events in a stream of bytes, which arrives cut anywhere, read as browsers read them: a line ends with a line
    * feed, a carriage return, or both; a line that starts with a colon is a comment, and is passed over, as is a field
    * that is not known; an empty line ends an event, which is emitted if it has data. What the stream ends within is
    * not an event.
    */
  def decode(bytes: Stream[Bytes]^): Stream[ServerSentEvent]^{bytes} =
    Stream.withEmitter[ServerSentEvent] { emit =>
      val data = new StringBuilder
      var hasData = false
      var event: Option[String] = None
      var id: Option[String] = None
      var retry: Option[Int] = None

      def field(line: String): Unit =
        val colon = line.indexOf(':')
        val name = if colon < 0 then line else line.substring(0, colon)
        val rest = if colon < 0 then "" else line.substring(colon + 1)
        val value = if rest.startsWith(" ") then rest.substring(1) else rest
        name match
          case "data" =>
            if hasData then data.append('\n')
            data.append(value)
            hasData = true
          case "event" => event = Some(value)
          case "id"    => if !value.contains('\u0000') then id = Some(value)
          case "retry" =>
            if value.nonEmpty && value.length <= 9 && value.forall(c => c >= '0' && c <= '9') then
              retry = Some(value.toInt)
          case _ => ()

      def line(text: String): Unit =
        if text.isEmpty then
          if hasData then emit(ServerSentEvent(data.toString, event, id, retry))
          data.clear()
          hasData = false
          event = None
          id = None
          retry = None
        else if text.charAt(0) != ':' then field(text)

      var pending = "" // arrived, and not yet ended
      var afterReturn = false // the last line ended with a carriage return: a line feed that follows is its end too
      var first = true
      for arrived <- Text.decoding(UTF_8)(bytes) do
        var text = arrived
        if first && text.nonEmpty then
          first = false
          if text.charAt(0) == '﻿' then text = text.substring(1) // a byte order mark is not of the first line
        if afterReturn && text.nonEmpty then
          afterReturn = false
          if text.charAt(0) == '\n' then text = text.substring(1)
        pending += text
        var from = 0
        var at = 0
        while at < pending.length do
          val c = pending.charAt(at)
          if c == '\n' || c == '\r' then
            line(pending.substring(from, at))
            if c == '\r' then
              if at + 1 == pending.length then afterReturn = true
              else if pending.charAt(at + 1) == '\n' then at += 1
            from = at + 1
          at += 1
        pending = pending.substring(from)
    }
