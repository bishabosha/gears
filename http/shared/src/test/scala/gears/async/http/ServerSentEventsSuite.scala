package gears.async.http

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.Future
import gears.async.default.given
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.tcp
import gears.async.tls.Tls
import gears.async.tls.TlsFixtures

import scala.concurrent.duration.*

/** Events sent by a server: as bytes, read back, and from a server to a client over TCP on the loopback. */
class ServerSentEventsSuite extends IoSuite:

  private def bytes(text: String): Chunk[Byte] = ByteChunk.wrap(text.getBytes("UTF-8"))

  private def decoded(chunks: Chunk[Byte]*)(using Async): List[ServerSentEvent] =
    ServerSentEvents.decode(Stream(chunks*)).runToList

  test("an event is written a line to each line of its data, and read back as it was") {
    Async.fromSync:
      val events = List(
        ServerSentEvent("one line"),
        ServerSentEvent("two\nlines", event = Some("update"), id = Some("7")),
        ServerSentEvent("", retry = Some(1500)),
        ServerSentEvent("ends with a break\n"),
        ServerSentEvent(" leading space, and a colon: kept")
      )
      val written = new String(ServerSentEvents.encoded(events(1)).toArray, "UTF-8")
      assertEquals(written, "event: update\nid: 7\ndata: two\ndata: lines\n\n")
      val read = decoded(events.map(ServerSentEvents.encoded)*)
      assertEquals(read, events)
  }

  test("events are read as browsers read them: any line ending, comments, fields unknown and without a value") {
    Async.fromSync:
      val text = "﻿: a comment\r\n" +
        "data: first\r\n\r\n" + // ended by a carriage return and a line feed
        "data:second\rdata\rdata: third line\r\r" + // by carriage returns alone, with a field of no value
        "event: named\nunknown: passed over\ndata: third\nid: 3\nretry: 20\n\n" +
        "event: no data, so no event\n\n" +
        "id: with\u0000nul\nretry: soon\ndata: fourth\n\n" + // an id with a NUL and a retry of no number are not taken
        "data: the stream ends within this one\n"
      val expected = List(
        ServerSentEvent("first"),
        ServerSentEvent("second\n\nthird line"),
        ServerSentEvent("third", Some("named"), Some("3"), Some(20)),
        ServerSentEvent("fourth")
      )
      val whole = decoded(bytes(text))
      assertEquals(whole, expected)
      // Wherever it is cut: between the bytes of a character, and between a carriage return and its line feed.
      val byByte = decoded(text.getBytes("UTF-8").toSeq.map(b => ByteChunk.wrap(Array(b)))*)
      assertEquals(byByte, expected)
  }

  private def handler(using AsyncOperations): HttpHandler = HttpHandler: (request, body) =>
    request.target match
      case "/events" =>
        // Counted here, and not by the clock, whose ticks may skip a count.
        var sent = request.header("Last-Event-ID").fold(0)(_.toInt)
        val events = Stream.ticks(5.millis).map { _ =>
          sent += 1
          ServerSentEvent(s"tick $sent", id = Some(sent.toString))
        }
        ServerSentEvents.response(events)
      case "/few" => ServerSentEvents.response(Stream(ServerSentEvent("a"), ServerSentEvent("b", Some("last"))))
      case _      => HttpResponse(404)

  private def exchanges(secure: Boolean)(using Io[backend.Interface], Async.Spawn): Unit =
    Scope {
      val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
      val tls = Tls.server(TlsFixtures.localhost)
      val serving = Future(HttpServer.serve(listener, handler, if secure then tls else null))
      val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
      def request(target: String, headers: Header*) =
        HttpRequest("GET", if secure then "https" else "http", authority, target, headers, HttpBody.Empty)
      val client = HttpClient(TlsFixtures.trusting)
      // A stream that the server would never end: the client takes what it wants, and its scope's end is the end.
      val ticks = Scope(ServerSentEvents.events(client.send(request("/events"))).take(3).runToList)
      assertEquals(ticks.map(_.data), List("tick 1", "tick 2", "tick 3"))
      // Connecting again, it says where it was.
      val more = Scope:
        val response = client.send(request("/events", Header("Last-Event-ID", ticks.last.id.get)))
        ServerSentEvents.events(response).take(2).runToList
      assertEquals(more.map(_.data), List("tick 4", "tick 5"))
      // One that the server ends is read to its end.
      val few = Scope(ServerSentEvents.events(client.send(request("/few"))).runToList)
      assertEquals(few, List(ServerSentEvent("a"), ServerSentEvent("b", Some("last"))))
      // What is not events is refused, by what it is.
      val refused = Scope:
        try
          ServerSentEvents.events(client.send(request("/nowhere")))
          0
        catch case e: HttpException => e.status
      assertEquals(refused, 404)
      serving.cancel()
    }

  test("a server's events reach a client as they are sent, for as long as it reads them") {
    Io.run(using backend)(exchanges(secure = false))
  }

  test("a server's events reach a client over a connection that is secured") {
    Io.run(using backend)(exchanges(secure = true))
  }
