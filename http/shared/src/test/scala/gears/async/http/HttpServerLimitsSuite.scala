package gears.async.http

import gears.async.Async
import gears.async.CancelSource
import gears.async.Future
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp

import java.io.IOException
import scala.concurrent.duration.*
import scala.util.Success
import scala.util.Try

/** What a server asks of its clients, and how it stops: over TCP on the loopback, the clients speaking HTTP/1.1 over
  * connections of their own, so that what becomes of a connection is seen.
  */
class HttpServerLimitsSuite extends IoSuite:

  /** How a connection that is read ends, and after how long: "closed", by an end or by a reset, for one that was
    * dropped, "data" where more came, and "open" where nothing did for longer than any of these tests waits: a server
    * that did not close, or a reset that was not taken, which is sent once. It is a failure of the test, and not a wait
    * without end.
    */
  private def ending(connection: Connection)(using Async): (String, FiniteDuration) =
    val began = System.nanoTime()
    connection.readWithin(10.seconds)
    val seen =
      try if connection.readOrNull() == null then "end" else "data"
      catch
        case _: IOException                           => "reset"
        case _: java.util.concurrent.TimeoutException => "open"
    (if seen == "data" || seen == "open" then seen else "closed", (System.nanoTime() - began).nanos)

  private def get(http: Http1, target: String)(using Async): (ResponseHead, String) =
    http.writeRequestHead(RequestHead("GET", target, Seq(Header("Host", "localhost"))))
    val head = http.readResponseHead()
    (head, new String(Http1.all(http.responseBody("GET", head)), "UTF-8"))

  test("a client that asks nothing in time is closed on: before its first request, and between one and the next") {
    Io.run(using backend):
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val settings = HttpServer.Settings(requestTimeout = 300.millis, idleTimeout = 600.millis)
        val handler: HttpHandler = HttpHandler(request => HttpResponse(200, Nil, HttpBody.text("ok")))
        val serving = Future(HttpServer.serve(listener, handler, settings = settings))
        val address = listener.address.asInstanceOf[IpSocketAddress]
        // Nothing asked at all, and a head begun and never finished: each is given the time for a request.
        val silent = Scope(ending(tcp.connect(address)))
        assert(silent._1 == "closed" && silent._2 >= 250.millis && silent._2 < 2.seconds, s"saying nothing: $silent")
        val slow = Scope:
          val connection = tcp.connect(address)
          connection.write(Bytes.wrap("GET / HTTP/1.1\r\nHost: loc".getBytes("UTF-8")))
          ending(connection)
        assert(slow._1 == "closed" && slow._2 >= 250.millis && slow._2 < 2.seconds, s"half a head: $slow")
        // One that asks is answered, however long it took between, within the time a connection is kept for.
        val kept = Scope:
          val connection = tcp.connect(address)
          val http = new Http1(connection)
          val first = get(http, "/")
          summon[Io[backend.Interface]].sleep(400) // longer than a request is given, shorter than a connection is kept
          val second = get(http, "/")
          (first._2, second._2, ending(connection))
        assertEquals((kept._1, kept._2), ("ok", "ok"))
        assert(kept._3._1 == "closed" && kept._3._2 >= 500.millis && kept._3._2 < 3.seconds, s"kept: ${kept._3}")
        serving.cancel()
      }
  }

  test("a request's body that is kept is not read once its request has been answered") {
    Io.run(using backend):
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        // Kept from one request to the next, as code that is not capture checked may: the next finds it over.
        var kept: Option[gears.async.streams.ByteSource] = None
        val handler: HttpHandler = HttpHandler: request =>
          val earlier = kept.map(before => scala.util.Try(before.readOrNull()))
          kept = Some(request.body)
          val said = earlier match
            case None                            => "the first"
            case Some(scala.util.Failure(e))     => e.getClass.getSimpleName
            case Some(scala.util.Success(chunk)) => s"read ${if chunk == null then "its end" else "more"}"
          HttpResponse(200, Nil, HttpBody.text(said))
        val serving = Future(HttpServer.serve(listener, handler))
        val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
        val client = HttpClient(gears.async.tls.TlsFixtures.trusting)
        def post(): String = Scope:
          val response = client.send(HttpRequest("POST", "http", authority, "/", Nil, HttpBody.text("a body")))
          new String(Http1.all(response.body), "UTF-8")
        val first = post()
        assertEquals(first, "the first")
        val second = post()
        assertEquals(second, "IllegalStateException")
        assertEquals(client.opened, 1)
        serving.cancel()
      }
  }

  test("a body longer than the server takes is refused, whether it says its length or not") {
    Io.run(using backend):
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val handler: HttpHandler =
          HttpHandler(request => HttpResponse(200, Nil, HttpBody.text(s"${Http1.all(request.body).length} bytes")))
        val serving = Future(HttpServer.serve(listener, handler, settings = HttpServer.Settings(maxBody = 1000)))
        val authority = s"localhost:${listener.address.asInstanceOf[IpSocketAddress].port}"
        val client = HttpClient(gears.async.tls.TlsFixtures.trusting)
        def post(body: HttpBody): (Int, String) = Scope:
          val response = client.send(HttpRequest("POST", "http", authority, "/", Nil, body))
          (response.status, new String(Http1.all(response.body), "UTF-8"))
        val within = post(HttpBody.Bytes(new Array[Byte](1000)))
        assertEquals(within, (200, "1000 bytes"))
        val over = post(HttpBody.Bytes(new Array[Byte](1001)))
        assertEquals(over._1, 413)
        val pieces = Stream(Seq.fill(4)(Bytes.wrap(new Array[Byte](300)))*)
        val streamed = post(HttpBody.Streamed(pieces))
        assertEquals(streamed._1, 413)
        val small = post(HttpBody.Streamed(Stream(Bytes.wrap(new Array[Byte](300)))))
        assertEquals(small, (200, "300 bytes"))
        serving.cancel()
      }
  }

  test("the limit of a body is a stage: so many bytes pass it, each run counted anew, and one more fails it") {
    Io.run(using backend):
      def pieces(count: Int) = Stream(Seq.fill(count)(Bytes.wrap(new Array[Byte](300)))*)
      val within = pieces(3).through(HttpBody.limit(1000))
      // Run twice, and counted from nothing each time.
      val first = within.runToList.map(_.size).sum
      val second = within.runToList.map(_.size).sum
      assertEquals((first, second), (900, 900))
      var passed = 0
      val failure = intercept[HttpException]:
        pieces(4).through(HttpBody.limit(1000)).foreach(chunk => passed += chunk.size)
      assertEquals(failure.status, 413)
      assertEquals(passed, 900) // what was within it was let by before the piece that was not
      // And of a body that is made as it is written.
      val body = HttpBody.Streamed(pieces(4)).through(HttpBody.limit(1000))
      intercept[HttpException](body.chunks.foreachDrop)
  }

  test("a server asked to stop answers what it was asked, closes what waits, and returns when that is done") {
    Io.run(using backend):
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val shutdown = CancelSource()
        val asked = Future.Promise[Unit]()
        val answer = Future.Promise[Unit]()
        val handler: HttpHandler = HttpHandler: request =>
          if request.target == "/slow" then
            asked.complete(Success(()))
            answer.asFuture.await
          HttpResponse(200, Nil, HttpBody.text(s"answered ${request.target}"))
        val serving = Future(HttpServer.serve(listener, handler, shutdown = shutdown.signal))
        val address = listener.address.asInstanceOf[IpSocketAddress]
        Scope {
          // One connection that waits between requests, and one whose request is being answered.
          val waiting = tcp.connect(address)
          val first = get(new Http1(waiting), "/quick")
          assertEquals(first._2, "answered /quick")
          assert(Http1.keptAlive(first._1.version, first._1.headers))
          val busy = new Http1(tcp.connect(address))
          busy.writeRequestHead(RequestHead("GET", "/slow", Seq(Header("Host", "localhost"))))
          asked.asFuture.await
          val began = System.nanoTime()
          shutdown.cancel()
          val closed = ending(waiting)
          assert(closed._1 == "closed" && closed._2 < 1.second, s"the connection that waited: $closed")
          assert(serving.poll().isEmpty, "the server returned with a request unanswered")
          // It listens no more: a client that comes now is refused, and does not wait for what will not take it.
          val late = Try(Scope { tcp.connect(address); () })
          assert(late.isFailure, "a client connected to a server that is stopping")
          assertEquals(listener.address, address)
          answer.complete(Success(()))
          val head = busy.readResponseHead()
          val text = new String(Http1.all(busy.responseBody("GET", head)), "UTF-8")
          assertEquals((head.status, text), (200, "answered /slow"))
          assert(!Http1.keptAlive(head.version, head.headers), "the connection was kept by a server that is stopping")
          val ended = serving.awaitResult
          assert(ended.isSuccess, s"the server ended with $ended")
          assert((System.nanoTime() - began).nanos < 10.seconds, "the server waited its time out")
        }
      }
  }

  for asked <- Seq(true, false); inOrder <- Seq(true, false) do
    val client = if asked then "has been answered" else "has asked for nothing yet"
    val stopped = if inOrder then "asked to stop" else "cancelled"
    test(s"a server that is $stopped does not wait for a client that $client") {
      Io.run(using backend):
        val took = Scope {
          val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
          val shutdown = CancelSource()
          val handler: HttpHandler = HttpHandler(_ => HttpResponse(200, Nil, HttpBody.text("answered")))
          val serving = Future(HttpServer.serve(listener, handler, shutdown = shutdown.signal))
          val address = listener.address.asInstanceOf[IpSocketAddress]
          Scope {
            val waiting = tcp.connect(address)
            if asked then get(new Http1(waiting), "/"): Unit
            // Connected after it, and answered: so that the server has the other by now.
            Scope(get(new Http1(tcp.connect(address)), "/")): Unit
            val began = System.nanoTime()
            if inOrder then shutdown.cancel() else serving.cancel()
            serving.awaitResult: Unit
            (System.nanoTime() - began).nanos
          }
        }
        assert(took < 1.second, s"it took ${took.toMillis} ms")
    }

  test("a handler is told the length a body said, and what its answer says for it is what can be said") {
    Io.run(using backend):
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val handler: HttpHandler = HttpHandler: request =>
          request.target match
            case "/length" =>
              Http1.all(request.body): Unit
              HttpResponse(200, Nil, HttpBody.text(request.length.toString))
            case "/head"  => HttpResponse(200, Seq(Header("Content-Length", "42")), HttpBody.Empty)
            case "/split" => HttpResponse(200, Seq(Header("X-Said", "one\r\nX-Other: two")), HttpBody.text("x"))
            case _        => HttpResponse(200, Nil, HttpBody.Source(request.body))
        val serving = Future(HttpServer.serve(listener, handler))
        val connection = tcp.connect(listener.address.asInstanceOf[IpSocketAddress])
        val http = new Http1(connection)
        def send(text: String): Unit = connection.write(Bytes.wrap(text.getBytes("UTF-8")))
        def answer(method: String): (ResponseHead, String) =
          val head = http.readResponseHead()
          (head, new String(Http1.all(http.responseBody(method, head)), "UTF-8"))
        // The length a request said, which is not among its headers, and none where it said none.
        send("POST /length HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\nhello")
        val said = answer("POST")._2
        assertEquals(said, "Some(5)")
        send("GET /length HTTP/1.1\r\nHost: localhost\r\n\r\n")
        val unsaid = answer("GET")._2
        assertEquals(unsaid, "None")
        // To HEAD there is no body to have a length: the handler says what it would have been.
        send("HEAD /head HTTP/1.1\r\nHost: localhost\r\n\r\n")
        val headed = answer("HEAD")
        assertEquals((headed._1.header("Content-Length"), headed._2), (Some("42"), ""))
        // A header that would begin another is the handler's failure, and is answered as one.
        send("GET /split HTTP/1.1\r\nHost: localhost\r\n\r\n")
        val split = answer("GET")._1
        assertEquals((split.status, split.header("X-Other")), (500, None))
        // A client that waits to be told before it sends its body, answered with the body itself: told first.
        send("POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n")
        val told = http.readResponseHead().status
        assertEquals(told, 100)
        send("hello")
        val echoed = answer("POST")
        assertEquals((echoed._1.status, echoed._2), (200, "hello"))
        serving.cancel()
      }
  }

  test("a request whose client goes while it is answered is given up, unless the server is told not to") {
    Io.run(using backend):
      for watched <- List(true, false) do
        Scope {
          val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
          val asked = Future.Promise[Unit]()
          val stopped = Future.Promise[Boolean]()
          val release = Future.Promise[Unit]()
          val handler: HttpHandler = HttpHandler: request =>
            if request.target == "/slow" then
              asked.complete(Success(()))
              try
                release.asFuture.await
                stopped.complete(Success(false))
              catch
                case e: java.util.concurrent.CancellationException =>
                  stopped.complete(Success(true))
                  throw e
            HttpResponse(200, Nil, HttpBody.text(s"answered ${request.target}"))
          val settings = HttpServer.Settings(stopWhenGone = watched)
          val serving = Future(HttpServer.serve(listener, handler, settings = settings))
          val address = listener.address.asInstanceOf[IpSocketAddress]
          // What a client sends while it is answered is the next request, and not its going: both are answered.
          Scope:
            val connection = tcp.connect(address)
            val http = new Http1(connection)
            val two = "GET /first HTTP/1.1\r\nHost: localhost\r\n\r\nGET /second HTTP/1.1\r\nHost: localhost\r\n\r\n"
            connection.write(Bytes.wrap(two.getBytes("UTF-8")))
            val answers = List.fill(2) {
              val head = http.readResponseHead()
              new String(Http1.all(http.responseBody("GET", head)), "UTF-8")
            }
            assertEquals(answers, List("answered /first", "answered /second"))
          // One that goes: what answers it is stopped where it waits, or goes on to its end.
          Scope:
            val connection = tcp.connect(address)
            new Http1(connection).writeRequestHead(RequestHead("GET", "/slow", Seq(Header("Host", "localhost"))))
            asked.asFuture.await
          if !watched then
            summon[gears.async.AsyncOperations].sleep(200)
            assert(stopped.asFuture.poll().isEmpty, "a request was given up by a server told not to")
            release.complete(Success(()))
          val up = stopped.asFuture.await
          assertEquals(up, watched)
          serving.cancel()
        }
  }

  test("requests sent one after another are answered at once where the server is told to, and written in order") {
    Io.run(using backend):
      // The last: one at a time, by a server that looks for a client that has gone, which reads the next request while
      // it answers one, and is not to answer it early.
      for (most, gone) <- List((4, false), (1, false), (1, true)) do
        Scope {
          val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
          val asked = Future.Promise[Unit]()
          val quick = Future.Promise[Unit]()
          val release = Future.Promise[Unit]()
          val handler: HttpHandler = HttpHandler: request =>
            request.target match
              case "/slow" =>
                asked.complete(Success(()))
                release.asFuture.await
                HttpResponse(200, Nil, HttpBody.text("slow"))
              case "/quick" =>
                quick.complete(Success(()))
                HttpResponse(200, Nil, HttpBody.text("quick"))
              case "/echo" => HttpResponse(200, Nil, HttpBody.Source(request.body))
              case other   => HttpResponse(200, Nil, HttpBody.text(other))
          val settings = HttpServer.Settings(pipelining = most, stopWhenGone = gone)
          val serving = Future(HttpServer.serve(listener, handler, settings = settings))
          val connection = tcp.connect(listener.address.asInstanceOf[IpSocketAddress])
          val http = new Http1(connection)
          def send(text: String): Unit = connection.write(Bytes.wrap(text.getBytes("UTF-8")))
          def answer(): String =
            val head = http.readResponseHead()
            assert(Http1.keptAlive(head.version, head.headers), "the connection was not kept")
            new String(Http1.all(http.responseBody("GET", head)), "UTF-8")
          send("GET /slow HTTP/1.1\r\nHost: localhost\r\n\r\nGET /quick HTTP/1.1\r\nHost: localhost\r\n\r\n")
          asked.asFuture.await
          if most > 1 then quick.asFuture.await // the second is answered while the first waits
          else
            summon[gears.async.AsyncOperations].sleep(150)
            assert(quick.asFuture.poll().isEmpty, "a request was answered before the one before it")
          release.complete(Success(()))
          val first = answer()
          val second = answer()
          assertEquals((first, second), ("slow", "quick"))
          // A request is not read past the body of the one before it, which is its answer here; and the connection
          // goes on to what is asked after.
          send("POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\nhelloGET /after HTTP/1.1\r\n")
          send("Host: localhost\r\n\r\n")
          val echoed = answer()
          val after = answer()
          assertEquals((echoed, after), ("hello", "/after"))
          serving.cancel()
        }
  }

  test("a server asked to stop gives what it is answering a time, and stops it there") {
    Io.run(using backend):
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        val shutdown = CancelSource()
        val asked = Future.Promise[Unit]()
        val handler: HttpHandler = HttpHandler: request =>
          asked.complete(Success(()))
          Future.Promise[Unit]().asFuture.await
          HttpResponse(200)
        val settings = HttpServer.Settings(grace = 300.millis)
        val serving = Future(HttpServer.serve(listener, handler, settings = settings, shutdown = shutdown.signal))
        Scope {
          val connection = tcp.connect(listener.address.asInstanceOf[IpSocketAddress])
          new Http1(connection).writeRequestHead(RequestHead("GET", "/", Seq(Header("Host", "localhost"))))
          asked.asFuture.await
          val began = System.nanoTime()
          shutdown.cancel()
          val ended = serving.awaitResult
          val took = (System.nanoTime() - began).nanos
          assert(ended.isSuccess, s"the server ended with $ended")
          assert(took >= 280.millis && took < 5.seconds, s"it stopped after ${took.toMillis} ms")
          connection.endOfOutput()
          val seen = ending(connection)
          assertEquals(seen._1, "closed")
        }
      }
  }
