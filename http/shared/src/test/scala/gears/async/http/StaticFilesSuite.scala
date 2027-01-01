package gears.async.http

import gears.async.Async
import gears.async.Future
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.testkit.HostFiles
import gears.async.streams.Scope
import gears.async.streams.net.tcp

class StaticFilesSuite extends IoSuite:

  /** What a server answers `method` for `target`, asked with `headers`: its head, and its body as text. */
  private def ask(http: Http1, target: String, method: String = "GET", headers: Seq[Header] = Nil)(using
      Async
  ): (ResponseHead, String) =
    http.writeRequestHead(RequestHead(method, target, Header("Host", "localhost") +: headers))
    val head = http.readResponseHead()
    (head, new String(Http1.all(http.responseBody(method, head)), "UTF-8"))

  test("a time is read as it is written in a header") {
    val at = 1_700_000_000_000L
    assertEquals(StaticFiles.time(HttpServer.date(at)), at)
    assertEquals(StaticFiles.time("Sun, 06 Nov 1994 08:49:37 GMT"), 784111777000L)
    assertEquals(StaticFiles.time("yesterday"), -1L)
  }

  test("the files of a directory are served: whole, in part, and not at all to a client that has them") {
    Io.run(using backend):
      Scope {
        val root = Scope.bracket(HostFiles.createTempDirectory("gears-static-"))(HostFiles.deleteDirectory(_))
        for name <- List("docs", "empty") do
          Scope.bracket { HostFiles.createDirectory(root.resolve(name)); root.resolve(name) }(
            HostFiles.deleteDirectory(_)
          )
        HostFiles.write(root.resolve("index.html"), "<p>home</p>".getBytes("UTF-8"))
        HostFiles.write(root.resolve("docs").resolve("index.html"), "<p>docs</p>".getBytes("UTF-8"))
        HostFiles.write(root.resolve("hello.txt"), "hello, world".getBytes("UTF-8"))
        HostFiles.write(root.resolve("a b.txt"), "spaced".getBytes("UTF-8"))
        HostFiles.write(root.resolve("nothing.bin"), Array.emptyByteArray)
        // Links: to what is in the directory, and to a file and a directory that are not.
        val outside = Scope.bracket(HostFiles.createTempDirectory("gears-outside-"))(HostFiles.deleteDirectory(_))
        HostFiles.write(outside.resolve("secret.txt"), "not served".getBytes("UTF-8"))
        HostFiles.write(outside.resolve("index.html"), "not served".getBytes("UTF-8"))
        HostFiles.createLink(root.resolve("linked.html"), root.resolve("hello.txt"))
        HostFiles.createLink(root.resolve("leaked.txt"), outside.resolve("secret.txt"))
        HostFiles.createLink(root.resolve("leaking"), outside)
        HostFiles.write(root.resolve("large.bin"), Array.tabulate[Byte](100_000)(i => ('a' + i % 26).toByte))

        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val handler = StaticFiles.handler(root.toString + "/")(using summon, filing)
        val serving = Future(HttpServer.serve(listener, handler))
        val connection = tcp.connect(listener.address.asInstanceOf[IpSocketAddress])
        val http = new Http1(connection)

        // A file, as what its name says it is, with how long it is and when it was changed.
        val (whole, text) = ask(http, "/hello.txt")
        assertEquals((whole.status, text), (200, "hello, world"))
        assertEquals(whole.header("Content-Type"), Some("text/plain; charset=utf-8"))
        assertEquals(whole.header("Content-Length"), Some("12"))
        assertEquals(whole.header("Accept-Ranges"), Some("bytes"))
        val tag = whole.header("ETag").get
        val changed = whole.header("Last-Modified").get
        assert(StaticFiles.time(changed) > 0, changed)

        val (asked, none) = ask(http, "/hello.txt", "HEAD")
        assertEquals((asked.status, none, asked.header("Content-Length")), (200, "", Some("12")))

        val (large, bytes) = ask(http, "/large.bin")
        assertEquals(
          (large.status, bytes.length, large.header("Content-Type")),
          (200, 100_000, Some("application/octet-stream"))
        )
        assertEquals(bytes.substring(99_990), "uvwxyzabcd")
        val (empty, nothing) = ask(http, "/nothing.bin")
        assertEquals((empty.status, nothing, empty.header("Content-Length")), (200, "", Some("0")))
        val (spaced, name) = ask(http, "/a%20b.txt?v=1")
        assertEquals((spaced.status, name), (200, "spaced"))

        // A directory: its index, where the path ends as a directory's does, and there is one.
        val (home, front) = ask(http, "/")
        assertEquals(
          (home.status, front, home.header("Content-Type")),
          (200, "<p>home</p>", Some("text/html; charset=utf-8"))
        )
        val (docs, inner) = ask(http, "/docs/")
        assertEquals((docs.status, inner), (200, "<p>docs</p>"))
        val (moved, _) = ask(http, "/docs")
        assertEquals((moved.status, moved.header("Location")), (301, Some("/docs/")))
        val (queried, _) = ask(http, "/docs?page=2")
        assertEquals((queried.status, queried.header("Location")), (301, Some("/docs/?page=2")))
        assertEquals(ask(http, "/empty/")(0).status, 404)

        // A link is followed to what is in the directory, as what it is named itself, and no further.
        val (linked, through) = ask(http, "/linked.html")
        assertEquals(
          (linked.status, through, linked.header("Content-Type")),
          (200, "hello, world", Some("text/html; charset=utf-8"))
        )
        for target <- List("/leaked.txt", "/leaking", "/leaking/", "/leaking/secret.txt", "/leaking/index.html") do
          assertEquals(ask(http, target)(0).status, 404, target)

        // What leads to nothing, or out of the directory, or is no path.
        for target <- List("/absent", "/hello.txt/", "/hello.txt/more", "/../hello.txt", "/docs/%2e%2e/%2e%2e/x") do
          assertEquals(ask(http, target)(0).status, 404, target)
        for target <- List("/%zz", "/a%00b", "/%4") do assertEquals(ask(http, target)(0).status, 400, target)
        val (refused, _) = ask(http, "/hello.txt", "POST")
        assertEquals((refused.status, refused.header("Allow")), (405, Some("GET, HEAD")))

        // A client that has the file is told so, by its tag or by when it was changed.
        val (had, _) = ask(http, "/hello.txt", headers = Seq(Header("If-None-Match", s"\"other\", $tag")))
        assertEquals((had.status, had.header("ETag")), (304, Some(tag)))
        assertEquals(ask(http, "/hello.txt", headers = Seq(Header("If-Modified-Since", changed)))(0).status, 304)
        assertEquals(ask(http, "/hello.txt", headers = Seq(Header("If-None-Match", "\"other\"")))(0).status, 200)
        val long = Header("If-Modified-Since", "Sun, 06 Nov 1994 08:49:37 GMT")
        assertEquals(ask(http, "/hello.txt", headers = Seq(long))(0).status, 200)

        // A part of it.
        def part(range: String, more: Header*): (Int, String, Option[String]) =
          val (head, body) = ask(http, "/hello.txt", headers = Header("Range", range) +: more)
          (head.status, body, head.header("Content-Range"))
        assertEquals(part("bytes=0-4"), (206, "hello", Some("bytes 0-4/12")))
        assertEquals(part("bytes=7-"), (206, "world", Some("bytes 7-11/12")))
        assertEquals(part("bytes=-5"), (206, "world", Some("bytes 7-11/12")))
        assertEquals(part("bytes=7-100"), (206, "world", Some("bytes 7-11/12")))
        assertEquals(part("bytes=12-"), (416, "", Some("bytes */12")))
        assertEquals(part("bytes=0-1,3-4"), (200, "hello, world", None))
        assertEquals(part("lines=1-2"), (200, "hello, world", None))
        assertEquals(part("bytes=0-4", Header("If-Range", tag)), (206, "hello", Some("bytes 0-4/12")))
        assertEquals(part("bytes=0-4", Header("If-Range", "\"other\"")), (200, "hello, world", None))
        serving.cancel()

        // Compressed on its way: no longer the very bytes its tag was of, nor to be asked for in parts; a part that
        // is asked for is sent as it is.
        HostFiles.write(root.resolve("long.txt"), ("a line of text\n" * 1000).getBytes("UTF-8"))
        val pressing = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val pressed = Future(HttpServer.serve(pressing, ContentEncoding.handler(handler)))
        val other = new Http1(tcp.connect(pressing.address.asInstanceOf[IpSocketAddress]))
        val gzip = Header("Accept-Encoding", "gzip")
        val (plain, _) = ask(other, "/long.txt")
        val (small, _) = ask(other, "/long.txt", headers = Seq(gzip))
        val strong = plain.header("ETag").get
        assertEquals(small.header("Content-Encoding"), Some("gzip"))
        assertEquals((small.header("ETag"), small.header("Accept-Ranges")), (Some("W/" + strong), None))
        assertEquals(
          ask(other, "/long.txt", headers = Seq(gzip, Header("If-None-Match", "W/" + strong)))(0).status,
          304
        )
        val (some, lines) = ask(other, "/long.txt", headers = Seq(gzip, Header("Range", "bytes=15-28")))
        assertEquals((some.status, lines, some.header("Content-Encoding")), (206, "a line of text", None))
        pressed.cancel()
      }
  }
