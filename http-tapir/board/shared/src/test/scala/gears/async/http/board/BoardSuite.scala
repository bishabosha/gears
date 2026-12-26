package gears.async.http.board

import gears.async.http.HttpClient
import gears.async.http.IoSuite
import gears.async.http.sttpclient.GearsBackend
import gears.async.io.Io
import gears.async.streams.Scope
import gears.async.streams.StreamApp
import gears.async.tls.TlsFixtures

import sttp.client4.*

/** The board's server asked by its own client, on the loopback: the tour, which checks every answer it is given. */
class BoardSuite extends IoSuite:

  private def toured(secure: Boolean): Unit =
    Io.run(using backend):
      given StreamApp.IoSupport = filing
      Scope:
        val context = if secure then TlsFixtures.localhost else null
        val server = BoardServer.described(BoardServer.Options(port = 0, quiet = true), "tests", context).start()
        val base = uri"${if secure then "https" else "http"}://localhost:${server.port}"
        var said = Vector.empty[String]
        try
          Scope:
            val client = new BoardClient(base, GearsBackend(HttpClient(TlsFixtures.trusting), compressSockets = true))
            Tour.run(client, line => said :+= line)
        catch case failure: Throwable => throw new AssertionError(s"After:\n${said.mkString("\n")}", failure)
        assertEquals(said.last, "the tour is over: everything was as it should be")
        assert(said.exists(_.contains(if secure then "over HTTP/2" else "over HTTP/1.1")), said.head)
        assert(said.contains("the web socket's messages were compressed (permessage-deflate)"), said)
        server.stop()

  test("the tour of the board finds everything as it should be, over HTTP/1.1")(toured(secure = false))

  test("a file sent as a form sends one is pinned as the bytes it is, and the page is the server's own") {
    Io.run(using backend):
      given StreamApp.IoSupport = filing
      Scope:
        val server = BoardServer.described(BoardServer.Options(port = 0, quiet = true), "tests", null).start()
        val base = uri"http://localhost:${server.port}"
        val backend = GearsBackend(HttpClient())
        val client = new BoardClient(base, backend)
        val session = client.login("a form")
        val note = client.create(NewNote("with a file"))
        // Not with the board's own client, which reads and writes as the server does: as any other client sends one.
        val sent = "the bytes of a file\n".getBytes("UTF-8")
        val answered = basicRequest
          .post(uri"$base/api/notes/${note.id}/attachment")
          .auth
          .bearer(session.token)
          .multipartBody(multipart("file", sent).fileName("plain.txt").contentType("text/plain"))
          .send(backend)
        assertEquals(answered.code.code, 200, answered.body)
        val pinned = client.notes().find(_.id == note.id).flatMap(_.attachment)
        assertEquals(
          pinned.map(a => (a.name, a.contentType, a.size)),
          Some(("plain.txt", "text/plain", sent.length.toLong))
        )
        assertEquals(pinned.map(_.checksum), Some(Checksum.of(sent)))
        // The page: each file as what it is, the same until the server is another, and nothing where there is none.
        val page = basicRequest.get(base).response(asStringAlways).send(backend)
        assertEquals(page.contentType.map(_.takeWhile(_ != ';')), Some("text/html"))
        assert(page.body.contains("<title>Board</title>"), page.body.take(200))
        val script = basicRequest.get(uri"$base/app.js").response(asStringAlways).send(backend)
        assertEquals(script.contentType.map(_.takeWhile(_ != ';')), Some("text/javascript"))
        val tag = script.header("ETag").get
        val again =
          basicRequest.get(uri"$base/app.js").header("If-None-Match", tag).response(asStringAlways).send(backend)
        assertEquals((again.code.code, again.body), (304, ""))
        assertEquals(basicRequest.get(uri"$base/nothing").response(asStringAlways).send(backend).code.code, 404)
        server.stop()
  }

  test("the tour of the board finds everything as it should be, secured and over HTTP/2")(toured(secure = true))
