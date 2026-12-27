package gears.async.io
package testkit

import gears.async.Async
import gears.async.CancelSignal
import gears.async.CancelSource
import gears.async.Future
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp
import gears.io.demos.DemoIO.InvalidFrame
import gears.streams.demos.StreamFrames

import java.io.EOFException
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.util.Failure
import scala.util.Success

/** The streams' TCP server (`gears.async.streams.net`) over a backend with IP stream sockets: a server on the loopback,
  * whose connections are streams, and clients that are the backend's own ops, so that what a peer sees of the server is
  * checked from outside it.
  */
trait StreamServerContract extends ContractSuite {
  val backend: Backend { type Interface <: IpStreams }

  /** How long a client waits for what the server should do. */
  private val Limit = 5.seconds

  private given StreamApp.IoSupport:
    object console extends Console:
      def printLine(msg: String)(using Async): Unit = ()
      def input: gears.async.streams.Stream[gears.async.streams.Chunk[Byte]] = gears.async.streams.Stream.empty
      def charset: java.nio.charset.Charset = java.nio.charset.StandardCharsets.UTF_8
    // The server's buffers are an arena of its own, freed when the server is released.
    def buffers()(using Scope, Async): Int => ByteBuffer =
      BufferArena.open().allocate

  /** Replies to each frame with the same frame, until the client ends or misbehaves: then the connection is closed. */
  private def echo(client: Connection): Stream[Nothing] =
    client.reads
      .through(StreamFrames.decode())
      .through(StreamFrames.encode)
      .through(client.writes)
      .handleErrorWith {
        case _: InvalidFrame | _: EOFException | _: IOException => Stream.empty
        case e                                                  => throw e
      }

  /** Runs a server of `handler`, `parallelism` connections at once, for `body`, which is given its address and the
    * future it runs in. It accepts nothing until `gate` is done.
    */
  private def serving[T](
      io: Io[backend.Interface],
      parallelism: Int = 4,
      gate: Future[Unit] | Null = null,
      connections: Int = 32
  )(
      handler: Connection => Stream[Nothing]
  )(body: (IpSocketAddress, Future[Unit]) => T)(using Async.Spawn): T = {
    val bound = Future.Promise[IpSocketAddress]()
    val server = Future {
      try
        Scope {
          val server = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0), connections)(using io)
          bound.complete(Success(server.address.asInstanceOf[IpSocketAddress]))
          val gated = Stream.evalSink(if gate != null then gate.await)
          // Each connection as its handler's stream: closed when that has ended.
          val handled = server.sessions(handler)
          (gated ++ handled).parJoin(parallelism).foreachDrop
        }
      catch
        case e: Throwable =>
          bound.complete(Failure(e)) // if it never bound; ignored if it had
          throw e
    }
    try body(bound.asFuture.await, server)
    finally {
      server.cancel()
      server.awaitResult
    }
  }

  private def connect(io: Io[backend.Interface], address: IpSocketAddress)(using Async): io.ops.Connection =
    opening(io)(slot => io.ops.connect(address, slot))

  /** These messages as frames, ready to write. */
  private def frames(messages: String*): ByteBuffer = {
    val encoded = messages.map(_.getBytes(StandardCharsets.UTF_8))
    val buf = allocate(encoded.map(_.length + 4).sum.max(1))
    for body <- encoded do buf.putInt(body.length).put(body)
    buf.flip()
    buf
  }

  /** Reads until `buf` is full, each read within the limit. */
  private def fill(io: Io[backend.Interface], conn: io.ops.Connection, buf: ByteBuffer)(using Async): Unit = {
    val read = io.ops.read(conn, buf)
    while buf.hasRemaining() do {
      val before = buf.position()
      io.perform(read, Limit)
      if buf.position() == before then throw new EOFException(s"The server ended after $before bytes of ${buf.limit()}")
    }
  }

  /** The next frame's message. */
  private def readFrame(io: Io[backend.Interface], conn: io.ops.Connection)(using Async): String = {
    val header = allocate(4)
    fill(io, conn, header)
    val body = allocate(header.getInt(0).max(1))
    body.limit(header.getInt(0))
    fill(io, conn, body)
    text(body)
  }

  /** What a client that has read all it was sent sees next: "end" when the server has closed or ended its output,
    * "reset" when it closed abruptly, "open" if nothing happens within the limit, "data" if there is more.
    */
  private def next(io: Io[backend.Interface], conn: io.ops.Connection, limit: FiniteDuration = Limit)(using
      Async
  ): String = {
    val buf = allocate(16)
    try {
      io.perform(io.ops.read(conn, buf), limit)
      if buf.position() == 0 then "end" else "data"
    } catch {
      case _: TimeoutException => "open"
      case _: IOException      => "reset"
    }
  }

  test("a connection's frames are replied to in order, and it is closed once the client has ended") {
    running { io ?=>
      serving(io)(echo) { (address, _) =>
        val client = connect(io, address)
        writeAll(io, client, frames("one", "", "three and more"))
        assertEquals(List.fill(3)(readFrame(io, client)), List("one", "", "three and more"))
        writeAll(io, client, frames("again"))
        assertEquals(readFrame(io, client), "again")
        assertEquals(next(io, client, 200.millis), "open") // it waits for more
        io.perform(io.ops.shutdownOutput(client))
        assertEquals(next(io, client), "end")
        close(io, client)
      }
    }
  }

  test("a frame that arrives a byte at a time, and one cut across writes, are each one message") {
    running { io ?=>
      serving(io)(echo) { (address, _) =>
        val client = connect(io, address)
        val dripped = frames("drip, drip")
        val one = allocate(1)
        while dripped.hasRemaining() do {
          one.clear()
          one.put(dripped.get()).flip()
          writeAll(io, client, one)
        }
        assertEquals(readFrame(io, client), "drip, drip")
        val big = "x" * 100000 // more than a read's buffer, and more than a write's
        val cut = frames(big, "tail")
        val whole = cut.limit()
        cut.limit(50000)
        writeAll(io, client, cut)
        settle(io)
        cut.limit(whole)
        // The reply is read as the rest is written: neither side waits for the other to take all of it first.
        val replies = Future(List.fill(2)(readFrame(io, client)))
        writeAll(io, client, cut)
        assertEquals(replies.await, List(big, "tail"))
        close(io, client)
      }
    }
  }

  test("a client that misbehaves is closed on, and the server goes on serving") {
    running { io ?=>
      serving(io)(echo) { (address, server) =>
        val invalid = connect(io, address)
        val length = allocate(4)
        length.putInt(-1).flip()
        writeAll(io, invalid, length)
        assertEquals(next(io, invalid), "end")

        val partial = connect(io, address)
        val cut = frames("never finished")
        cut.limit(7)
        writeAll(io, partial, cut)
        io.perform(io.ops.shutdownOutput(partial))
        assertEquals(next(io, partial), "end")

        val silent = connect(io, address)
        io.perform(io.ops.shutdownOutput(silent))
        assertEquals(next(io, silent), "end")

        val after = connect(io, address)
        writeAll(io, after, frames("still here"))
        assertEquals(readFrame(io, after), "still here")
        assert(server.poll().isEmpty, "the server has ended")
        List(invalid, partial, silent, after).foreach(close(io, _))
      }
    }
  }

  test("more clients than are served at once are each served when their turn comes") {
    running { io ?=>
      serving(io, parallelism = 2)(echo) { (address, _) =>
        val clients = List.fill(7)(connect(io, address))
        for (client, i) <- clients.zipWithIndex do writeAll(io, client, frames(s"client $i"))
        // Two are replied to and held; the others wait for theirs to end.
        val replied = clients.take(2).map(readFrame(io, _))
        assertEquals(replied, List("client 0", "client 1"))
        var served = 2
        for (client, i) <- clients.zipWithIndex do {
          if i >= 2 then {
            assertEquals(readFrame(io, client), s"client $i")
            served += 1
          }
          io.perform(io.ops.shutdownOutput(client)) // its turn is over: the next is taken
          assertEquals(next(io, client), "end")
          close(io, client)
        }
        assertEquals(served, 7)
      }
    }
  }

  test("a server with buffers for fewer connections than come serves the rest as the others close") {
    running { io ?=>
      serving(io, connections = 2)(echo) { (address, _) =>
        val clients = List.fill(5)(connect(io, address))
        for (client, i) <- clients.zipWithIndex do writeAll(io, client, frames(s"client $i"))
        // Two have their buffers and are replied to, whichever they are: several accept at once.
        val replied = AtomicInteger(0)
        val leave = Future.Promise[Unit]()
        val served = clients.zipWithIndex.map { (client, i) =>
          Future {
            val reply = readFrame(io, client)
            replied.incrementAndGet()
            leave.asFuture.await
            io.perform(io.ops.shutdownOutput(client)) // it closes, and its buffers go to the next
            val end = next(io, client)
            close(io, client)
            (reply, end)
          }
        }
        io.perform(io.ops.timer(300.millis))
        assertEquals(replied.get(), 2)
        leave.complete(Success(()))
        assertEquals(served.map(_.await), List.tabulate(5)(i => (s"client $i", "end")))
      }
    }
  }

  test("connections that wait for the buffers of one that closes are served one after another") {
    running { io ?=>
      serving(io, connections = 1)(echo) { (address, _) =>
        // Alone until it is replied to, so that it is the one with the buffers: of several that are accepted at once
        // any may be the first to have them.
        val first = connect(io, address)
        writeAll(io, first, frames("first"))
        assertEquals(readFrame(io, first), "first")
        // The others are accepted too, as many as are served at once, and wait for the two buffers it has.
        val others = List.fill(3)(connect(io, address))
        assertEquals(next(io, others.head, 200.millis), "open")
        close(io, first)
        // Whichever of them has both is the one that is served, and no two have one each.
        val served = others.map { client =>
          Future {
            writeAll(io, client, frames("another"))
            val reply = readFrame(io, client)
            close(io, client)
            reply
          }
        }
        assertEquals(served.map(_.await), List.fill(3)("another"))
      }
    }
  }

  test("a connection that outlives its server reads and writes nothing in the buffers that were the server's") {
    running { io ?=>
      val marked = new MarkedBuffers(allocate)
      Scope { (outer: Scope) ?=>
        val (client, connection) = Scope {
          val server = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))(using io, marked)
          val client = connect(io, server.address.asInstanceOf[IpSocketAddress])
          (client, server.accept()(using outer))
        }
        assert(marked.count > 0)
        writeAll(io, client, frames("late"))
        intercept[ClosedChannelException](connection.readOrNull())
        intercept[ClosedChannelException](connection.write(Chunk(1.toByte)))
        assertEquals(marked.writtenSince, 0)
        connection.abandon()
        close(io, client)
      }
    }
  }

  test("a server's buffers are freed once the read that is under way in one of them is over") {
    running { io ?=>
      val marked = new MarkedBuffers(allocate)
      Scope { (outer: Scope) ?=>
        val (client, reading, writing) = Scope {
          val server = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))(using io, marked)
          val client = connect(io, server.address.asInstanceOf[IpSocketAddress])
          val connection = server.accept()(using outer)
          connection.abandon()
          val reading = Future(connection.readOrNull())
          val writing = Future {
            io.perform(io.ops.timer(200.millis))
            writeAll(io, client, frames("in time"))
          }
          settle(io)
          (client, reading, writing)
        }
        writing.await
        val read = reading.await
        assertEquals(read.nn.size, 4 + "in time".length)
        assertEquals(marked.writtenSince, 0)
        close(io, client)
      }
    }
  }

  test("writes made at once to a connection each go out whole, whatever their size") {
    running { io ?=>
      // Small ones, and some of more than a buffer, which are written a buffer at a time: none within another.
      val messages = (0 until 40).map(i => s"message $i " + "x" * (if i % 10 == 9 then 20000 else i))
      def burst(client: Connection): Stream[Nothing] =
        Stream(messages*)
          .parEvalSink(16) { message =>
            val body = gears.async.streams.Text.encode(message, StandardCharsets.UTF_8)
            client.write(gears.async.streams.Binary.encodeInt(body.size) ++ body)
          }
      serving(io)(burst) { (address, _) =>
        val client = connect(io, address)
        try
          val got = List.fill(messages.size)(readFrame(io, client))
          assertEquals(got.sorted, messages.toList.sorted)
          assertEquals(next(io, client), "end")
        finally close(io, client)
      }
    }
  }

  test("a client that is a stream too exchanges frames with the server, and closes when it is released") {
    running { io ?=>
      val closed = Future.Promise[Unit]()
      // The echo, which says when its client has ended: its stream is over.
      def watched(client: Connection): Stream[Nothing] =
        echo(client) ++ Stream.evalSink(closed.complete(Success(())))
      serving(io)(watched) { (address, _) =>
        val replies = Scope {
          val server = tcp.connect(address)(using io)
          val requests = Stream("one", "", "x" * 20000).through(StreamFrames.encode).through(server.writes)
          val replies = server.reads.through(StreamFrames.decode()).take(3)
          replies.concurrently(requests).runToList
        }
        assertEquals(replies, List("one", "", "x" * 20000))
        // The connection was released when its use ended: the server saw its end.
        closed.asFuture.await
        // And directly, with no stream: a write, then reads to the reply.
        val reply = Scope {
          val server = tcp.connect(address)(using io)
          server.write(
            Chunk.empty ++ gears.async.streams.Binary.encodeInt(2) ++ gears.async.streams.Text
              .encode("hi", StandardCharsets.UTF_8)
          )
          var got: Chunk[Byte] = Chunk.empty
          while got.size < 6 do got ++= server.read().getOrElse(throw new EOFException("the server ended"))
          gears.async.streams.Text.decode(got.drop(4), StandardCharsets.UTF_8)
        }
        assertEquals(reply, "hi")
      }
    }
  }

  test("a client's connections share its buffers: as many at once as it has them for, the next when one is released") {
    running { io ?=>
      serving(io)(echo) { (address, _) =>
        def exchange(server: Connection, message: String)(using Async): String = {
          val body = gears.async.streams.Text.encode(message, StandardCharsets.UTF_8)
          server.write(gears.async.streams.Binary.encodeInt(body.size) ++ body)
          var got: Chunk[Byte] = Chunk.empty
          while got.size < 4 + body.size do got ++= server.read().getOrElse(throw new EOFException("the server ended"))
          gears.async.streams.Text.decode(got.drop(4), StandardCharsets.UTF_8)
        }
        Scope {
          val client = tcp.client(connections = 2)(using io)
          assertEquals(client.connections, 2)
          val release = Future.Promise[Unit]()
          val first = Future(Scope {
            val server = client.connect(address)
            val reply = exchange(server, "first")
            release.asFuture.await
            reply
          })
          val second = Future(Scope(exchange(client.connect(address), "second")))
          assertEquals(second.await, "second") // two at once
          // With the first still open, two more: one has the second's buffers, the other waits for the first's.
          val third = Future(Scope {
            val server = client.connect(address)
            val reply = exchange(server, "third")
            release.asFuture.await
            reply
          })
          settle(io)
          val fourth = Future(Scope(exchange(client.connect(address), "fourth")))
          settle(io)
          assert(fourth.poll().isEmpty, "a third connection of two was open at once")
          release.complete(Success(()))
          assertEquals(List(first, third, fourth).map(_.await), List("first", "third", "fourth"))
          // One after another, the same buffers again: nothing was lost with the connections that were closed.
          for i <- 1 to 5 do assertEquals(Scope(exchange(client.connect(address), s"again $i")), s"again $i")
        }
      }
    }
  }

  /** Sends `message` as a frame and reads the frame that comes back. */
  private def exchangeFrame(server: Connection, message: String)(using Async): String = {
    val body = gears.async.streams.Text.encode(message, StandardCharsets.UTF_8)
    server.write(gears.async.streams.Binary.encodeInt(body.size) ++ body)
    var got: Chunk[Byte] = Chunk.empty
    while got.size < 4 + body.size do got ++= server.read().getOrElse(throw new EOFException("the server ended"))
    gears.async.streams.Text.decode(got.drop(4), StandardCharsets.UTF_8)
  }

  /** An address on the loopback that nothing listens on: a server's, once the server is gone. */
  private def unbound(io: Io[backend.Interface])(using Async): IpSocketAddress =
    Scope:
      tcp
        .bind(IpSocketAddress(IpAddress.IPv4Loopback, 0), connections = 1)(using io)
        .address
        .asInstanceOf[IpSocketAddress]

  test("connectFirst goes on at once from an address that refuses, to the one that answers") {
    running { io ?=>
      serving(io)(echo) { (address, _) =>
        val dead = List(unbound(io), unbound(io))
        // Buffers for one connection only: the attempts take none. And a delay beyond the limit: a refusal does
        // not wait for it.
        val reply = gears.async.withTimeoutOption(Limit) {
          Scope {
            val client = tcp.client(connections = 1)(using io)
            val first = Scope(exchangeFrame(client.connectFirst(dead :+ address, attemptDelay = 1.minute), "first"))
            // And again: the connection gave its buffers back, and the attempts left nothing behind.
            first -> Scope(exchangeFrame(client.connectFirst(address :: dead, attemptDelay = 1.minute), "again"))
          }
        }
        assertEquals(reply, Some("first" -> "again"))
      }
    }
  }

  test("connectFirst fails as its last attempt did when no address answers, the others' failures in it") {
    running { io ?=>
      val dead = List(unbound(io), unbound(io), unbound(io))
      val outcome = gears.async.withTimeoutOption(Limit) {
        Scope {
          val client = tcp.client(connections = 1)(using io)
          try
            Scope { client.connectFirst(dead, attemptDelay = 1.minute); () }
            None
          catch case e: IOException => Some(e)
        }
      }
      assert(outcome.isDefined, "the attempts waited for their delay")
      val failure = outcome.get.getOrElse(fail("it connected to an address nothing listens on"))
      assertEquals(failure.getSuppressed.length, 2)
      val none = intercept[IllegalArgumentException] {
        Scope(Scope { tcp.client(connections = 1)(using io).connectFirst(Nil); () })
      }
      assert(none.getMessage.contains("No address"))
    }
  }

  /** An address that should neither answer nor refuse: one set aside for documentation (RFC 5737), which nothing routes
    * to. Where there is no route at all an attempt on it fails at once, which the checks allow for.
    */
  private val silent = IpSocketAddress(IpAddress.ipv4(192, 0, 2, 1), 9)

  test("connectFirst goes on from an address that does not answer, after its delay, to the one that does") {
    running { io ?=>
      serving(io)(echo) { (address, _) =>
        val reply = gears.async.withTimeoutOption(Limit) {
          Scope {
            val client = tcp.client(connections = 1)(using io)
            Scope(exchangeFrame(client.connectFirst(List(silent, address), attemptDelay = 100.millis), "second"))
          }
        }
        assertEquals(reply, Some("second"))
      }
    }
  }

  test("connectFirst gives up on addresses that do not answer when its time is out, and fails saying so") {
    running { io ?=>
      val start = System.nanoTime()
      val outcome = gears.async.withTimeoutOption(Limit) {
        Scope {
          val client = tcp.client(connections = 1)(using io)
          try
            Scope { client.connectFirst(List(silent, silent), attemptDelay = 50.millis, timeout = 400.millis); () }
            None
          catch case e: IOException => Some(e)
        }
      }
      val took = (System.nanoTime() - start) / 1_000_000
      assert(outcome.isDefined, s"it was still waiting after $took ms")
      val failure = outcome.get.getOrElse(fail("it connected to an address nothing answers at"))
      // Out of time, where the address is silent; where nothing routes to it, the attempts' own failure.
      assert(took < 3000, s"it took $took ms")
      if took >= 400 then assert(failure.getMessage.contains("within"), failure.getMessage)
    }
  }

  test("a host is connected to by its name, at whichever of its addresses answers") {
    running { io ?=>
      assume(io.ops.isInstanceOf[Resolving], "the backend resolves no names")
      val resolving = io.asInstanceOf[Io[IpStreams & Resolving]]
      // The server is at the IPv4 loopback alone: if `localhost` has an IPv6 address too, that is tried first, and
      // refused.
      serving(io)(echo) { (address, _) =>
        val reply = gears.async.withTimeoutOption(Limit) {
          Scope(exchangeFrame(tcp.connect("localhost", address.port)(using resolving), "by name"))
        }
        assertEquals(reply, Some("by name"))
        val literal = Scope(exchangeFrame(tcp.connect("127.0.0.1", address.port)(using resolving), "by address"))
        assertEquals(literal, "by address")
      }
    }
  }

  test("a connection whose output is ended is still read, and closed once") {
    running { io ?=>
      val received = Future.Promise[Int]()
      def handler(client: Connection): Stream[Nothing] = Stream.evalSink {
        client.write(gears.async.streams.Text.encode("bye", StandardCharsets.UTF_8))
        client.endOfOutput()
        client.endOfOutput() // asked for twice, done once
        var size = 0
        for chunk <- client.reads do size += chunk.size
        received.complete(Success(size))
      }
      serving(io)(handler) { (address, _) =>
        val client = connect(io, address)
        val reply = allocate(3)
        fill(io, client, reply)
        assertEquals(text(reply), "bye")
        assertEquals(next(io, client), "end")
        writeAll(io, client, bytes("after the end"))
        io.perform(io.ops.shutdownOutput(client))
        assertEquals(received.asFuture.await, 13)
        close(io, client)
      }
    }
  }

  test("a server that is stopped closes the connections it is serving, and its listener") {
    running { io ?=>
      val serving0 = AtomicInteger(0)
      def counted(client: Connection): Stream[Nothing] =
        Stream.evalSink { serving0.incrementAndGet(); () }
      var clients = List.empty[io.ops.Connection]
      var at: IpSocketAddress | Null = null
      serving(io)(echo) { (address, _) =>
        at = address
        clients = List.fill(3)(connect(io, address))
        for client <- clients do {
          writeAll(io, client, frames("hello"))
          assertEquals(readFrame(io, client), "hello") // each is being served, and waits for more
        }
      }
      // The server's future has ended: every client sees it go, and nothing listens there any longer.
      assertEquals(clients.map(next(io, _)), List("end", "end", "end"))
      val refused = attempt(io, io.ops.connect(at.nn, Slot[io.ops.Connection]()))
      assert(refused.isInstanceOf[IOException], s"connecting to a stopped server: $refused")
      clients.foreach(close(io, _))
    }
  }

  test("a server that is stopped closes a connection as it would have: what its client sent unread is not a reset") {
    running { io ?=>
      val held = Future.Promise[Unit]()
      // Holds the connection without reading it.
      def idle(client: Connection): Stream[Nothing] = Stream.evalSink {
        held.complete(Success(()))
        Future.Promise[Unit]().asFuture.await
      }
      val began = System.nanoTime()
      val seen = serving(io)(idle) { (address, _) =>
        val client = connect(io, address)
        writeAll(io, client, bytes("never read by the handler"))
        held.asFuture.await
        settle(io)
        // What the client sees when the server goes; it then ends too, as a client does, so the close need not wait.
        Future {
          val seen = next(io, client)
          io.perform(io.ops.shutdownOutput(client))
          seen
        }
      }
      assertEquals(seen.await, "end")
      assert((System.nanoTime() - began).nanos < 1500.millis, "the close waited out its linger")
    }
  }

  test("a server that is stopped closes the connections it had accepted and not yet begun to serve") {
    running { io ?=>
      val gate = Future.Promise[Unit]()
      var clients = List.empty[io.ops.Connection]
      serving(io, parallelism = 1, gate = gate.asFuture)(echo) { (address, _) =>
        // All are connected before the server accepts any: it takes them at once, serves the first, and holds the
        // others.
        clients = List.fill(4)(connect(io, address))
        writeAll(io, clients.head, frames("first"))
        gate.complete(Success(()))
        assertEquals(readFrame(io, clients.head), "first")
        settle(io)
      }
      assertEquals(clients.map(next(io, _)).filter(_ == "open"), Nil)
      clients.foreach(close(io, _))
    }
  }

  test("connections acquired at once, from several futures, are each another client's") {
    running { io ?=>
      Scope {
        val server = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0), 8)(using io)
        val address = server.address.asInstanceOf[IpSocketAddress]
        // All connected before any is acquired: the first to acquire accepts them together, and the others take theirs
        // of what it accepted.
        val clients = List.fill(3)(connect(io, address))
        for (client, i) <- clients.zipWithIndex do writeAll(io, client, frames(s"client $i"))
        val served = List.fill(3)(Future(Stream.scoped(echo(server.accept())).foreachDrop))
        for (client, i) <- clients.zipWithIndex do assertEquals(readFrame(io, client), s"client $i")
        clients.foreach(close(io, _))
        served.foreach(_.await)
      }
    }
  }

  test("an acquiring that is cancelled while it waits for a client leaves the server to accept the next") {
    running { io ?=>
      Scope {
        val server = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0), 8)(using io)
        val address = server.address.asInstanceOf[IpSocketAddress]
        val waiting = Future(Scope { server.accept(); () })
        val behind = Future(Scope { server.accept(); () }) // waits for its turn, behind the first
        settle(io)
        waiting.cancel()
        behind.cancel()
        val held1 = waiting.awaitResult.isFailure
        assert(held1)
        val held2 = behind.awaitResult.isFailure
        assert(held2)
        val serving = Future(Stream.scoped(echo(server.accept())).foreachDrop)
        val client = connect(io, address)
        writeAll(io, client, frames("after"))
        assertEquals(readFrame(io, client), "after")
        close(io, client)
        serving.await
      }
    }
  }

  /** A server of `handler` that goes on until `shutdown` is cancelled, and for `grace` after: for `body`, which is
    * given its address and the future it runs in.
    */
  private def stopping[T](io: Io[backend.Interface], shutdown: CancelSignal, grace: FiniteDuration)(
      handler: Connection => Stream[Nothing]
  )(body: (IpSocketAddress, Future[Unit]) => T)(using Async.Spawn): T = {
    val bound = Future.Promise[IpSocketAddress]()
    val server = Future {
      try
        Scope {
          val server = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0), 8)(using io)
          bound.complete(Success(server.address.asInstanceOf[IpSocketAddress]))
          server.sessions(handler, shutdown).parJoin(4).until(shutdown, grace)(using io).foreachDrop
        }
      catch
        case e: Throwable =>
          bound.complete(Failure(e))
          throw e
    }
    try body(bound.asFuture.await, server)
    finally {
      server.cancel()
      server.awaitResult
    }
  }

  test("a server asked to stop accepts no more, serves those it has to their end, and then ends") {
    running { io ?=>
      val shutdown = CancelSource()
      stopping(io, shutdown.signal, grace = 20.seconds)(echo) { (address, server) =>
        val clients = List.fill(2)(connect(io, address))
        for client <- clients do {
          writeAll(io, client, frames("before"))
          assertEquals(readFrame(io, client), "before")
        }
        val began = System.nanoTime()
        shutdown.cancel()
        settle(io)
        // Those it has are served as before, while one that comes now is not: it waits with the system, unanswered.
        val late = connect(io, address)
        writeAll(io, late, frames("too late"))
        for client <- clients do {
          writeAll(io, client, frames("after"))
          assertEquals(readFrame(io, client), "after")
        }
        assertEquals(next(io, late, 200.millis), "open")
        assert(server.poll().isEmpty, "the server ended while it had clients")
        // When the last of them has ended, so has the server, long before its time is out.
        for client <- clients do {
          io.perform(io.ops.shutdownOutput(client))
          assertEquals(next(io, client), "end")
          close(io, client)
        }
        val ended = server.awaitResult
        assert(ended.isSuccess, s"the server ended with $ended")
        assert((System.nanoTime() - began).nanos < 10.seconds, "the server waited its time out")
        // And what came too late finds the listener gone.
        val held3 = Set("end", "reset")(next(io, late))
        assert(held3, "the late client was left open")
        close(io, late)
      }
    }
  }

  test("a server asked to stop, whose clients do not end in the time it gives them, stops them there") {
    running { io ?=>
      val shutdown = CancelSource()
      stopping(io, shutdown.signal, grace = 300.millis)(echo) { (address, server) =>
        val client = connect(io, address)
        writeAll(io, client, frames("staying"))
        assertEquals(readFrame(io, client), "staying")
        val began = System.nanoTime()
        shutdown.cancel()
        assertEquals(next(io, client, 150.millis), "open") // within its time
        // What the client sees when its time is out; it then ends too, so the close need not wait for it.
        val seen = next(io, client)
        io.perform(io.ops.shutdownOutput(client))
        assertEquals(seen, "end")
        val ended = server.awaitResult
        assert(ended.isSuccess, s"the server ended with $ended")
        val took = (System.nanoTime() - began).nanos
        assert(took >= 280.millis && took < 3.seconds, s"it stopped after ${took.toMillis} ms")
        close(io, client)
      }
    }
  }

  test("a wait is given up when a stop is asked for, and what was not waiting is not") {
    running { io ?=>
      val shutdown = CancelSource()
      val done = shutdown.signal.interrupts(1 + 1)
      assertEquals(done, Some(2))
      val failed = scala.util.Try(shutdown.signal.interrupts[Int](throw new IllegalStateException("its own")))
      assert(failed.failed.toOption.exists(_.isInstanceOf[IllegalStateException]), s"$failed")
      val released = AtomicInteger(0)
      val waiting = Future {
        shutdown.signal.interrupts {
          try Future.Promise[Unit]().asFuture.await
          finally released.incrementAndGet()
        }
      }
      val counting = Future(Stream.ticks(10.millis)(using io).until(shutdown.signal).runToList.size)
      io.sleep(100)
      assert(waiting.poll().isEmpty && !shutdown.signal.isCancelled)
      shutdown.cancel()
      shutdown.cancel() // as often as it likes
      val gaveUp = waiting.await
      assertEquals((gaveUp, released.get()), (None, 1))
      val counted = counting.await
      assert(counted >= 2, s"$counted ticks before the stop")
      // And once it is asked for nothing is begun.
      val after = shutdown.signal.interrupts(released.incrementAndGet())
      assertEquals((after, released.get()), (None, 1))
      val none = Stream(1, 2, 3).until(shutdown.signal).runToList
      assertEquals(none, Nil)
      shutdown.signal.join()
    }
  }

  test("a connection that is given up is closed at once, without waiting for its peer to end") {
    running { io ?=>
      def dropped(client: Connection): Stream[Nothing] = Stream.evalSink(client.abandon())
      serving(io)(dropped) { (address, _) =>
        val client = connect(io, address)
        val began = System.nanoTime()
        // The client never ends its output, which a close that is not given up would wait for.
        val seen = next(io, client)
        assert(Set("end", "reset")(seen), seen)
        assert((System.nanoTime() - began).nanos < 1.second, "the close waited for the client")
        close(io, client)
      }
    }
  }

  test("a connection that is reset is closed with a reset, which its peer reads as a failure and not an end") {
    running { io ?=>
      def cut(client: Connection): Stream[Nothing] = Stream.evalSink(client.reset())
      serving(io)(cut) { (address, _) =>
        // The server resets as soon as it accepts, which may be before the client knows it has connected: the reset
        // is then the connecting's failure, and no less a reset.
        val connecting =
          try connect(io, address)
          catch { case e: IOException => e }
        connecting match {
          case _: IOException => ()
          case opened         =>
            val client = opened.asInstanceOf[io.ops.Connection]
            // The client has sent nothing, and nothing of its own is unread: only the reset tells it.
            // A reset is sent once, and a system may not take it (macOS limits how many it answers in a time): a
            // client that hears nothing is told when it next sends, as one is of any peer that went.
            val seen = next(io, client) match {
              case "open" =>
                io.perform(io.ops.timer(500.millis))
                attempt(io, io.ops.write(client, bytes("x")))
                next(io, client)
              case seen => seen
            }
            assertEquals(seen, "reset")
            close(io, client)
        }
      }
    }
  }

  test("a connection knows the address it is at, and its peer's") {
    running { io ?=>
      val seen = Future.Promise[(IpSocketAddress | UnixAddress, IpSocketAddress | UnixAddress)]()
      def told(client: Connection): Stream[Nothing] =
        Stream.evalSink(seen.complete(Success((client.localAddress, client.peerAddress))))
      serving(io)(told) { (address, _) =>
        val client = connect(io, address)
        val (local, peer) = seen.asFuture.await
        assertEquals(local, address)
        assertEquals(peer, io.ops.localAddress(client))
        close(io, client)
      }
    }
  }

  test("a stream that is given a time for each element may be run again, later and at once") {
    running { io ?=>
      given Io[backend.Interface] = io
      val stream = Stream
        .withEmitter[Int](emit =>
          for n <- 1 to 3 do
            io.sleep(20)
            emit(n)
        )
        .idleTimeout(200.millis)
      assertEquals(stream.runToList, List(1, 2, 3))
      io.sleep(300) // for longer than which the first run has had nothing
      assertEquals(stream.runToList, List(1, 2, 3))
      val both = List.fill(2)(Future(stream.runToList)).map(_.await)
      assertEquals(both, List.fill(2)(List(1, 2, 3)))
    }
  }

  test("whoever waits for a connection as the server ends is told at once") {
    running { io ?=>
      Scope { (outer: Scope) ?=>
        val waiting = Scope {
          val server = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))(using io, summon[StreamApp.IoSupport])
          val waiting = List.fill(2)(Future(server.accept()(using outer)))
          settle(io)
          waiting
        }
        val began = System.nanoTime()
        val outcomes = waiting.map(_.awaitResult)
        val took = (System.nanoTime() - began).nanos
        assert(outcomes.forall(_.isFailure))
        assert(took < 1.second, s"the server's end was not taken for one for $took")
      }
    }
  }

  test("a stream that has nothing for too long fails, and one that keeps having something does not") {
    running { io ?=>
      given Io[backend.Interface] = io
      def impatient(client: Connection): Stream[Nothing] =
        client.reads
          .idleTimeout(300.millis)
          .through(StreamFrames.decode())
          .through(StreamFrames.encode)
          .through(client.writes)
          .handleErrorWith {
            case _: TimeoutException =>
              client.abandon()
              Stream.empty
            case _: IOException => Stream.empty
            case e              => throw e
          }
      serving(io)(impatient) { (address, _) =>
        val client = connect(io, address)
        // For longer than the limit in all, and never as long between two.
        for i <- 1 to 8 do {
          writeAll(io, client, frames(s"frame $i"))
          assertEquals(readFrame(io, client), s"frame $i")
          io.sleep(100)
        }
        val began = System.nanoTime()
        val seen = next(io, client)
        val took = (System.nanoTime() - began).nanos
        assert(Set("end", "reset")(seen), seen)
        assert(took >= 150.millis && took < 2.seconds, s"closed after ${took.toMillis} ms of nothing")
        close(io, client)
      }
    }
  }

  /** What `reading` came to, once it has, which is not to take longer than the limit. */
  private def settled[T](io: Io[backend.Interface], reading: Future[T])(using Async): scala.util.Try[T] = {
    val until = System.nanoTime() + Limit.toNanos
    while reading.poll().isEmpty && System.nanoTime() < until do io.sleep(10)
    reading.poll().getOrElse(Failure(new AssertionError(s"nothing came of it in $Limit")))
  }

  test("a connection used after its scope has ended is not one that another's bytes are touched by") {
    running { io ?=>
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))(using io)
        val address = listener.address.asInstanceOf[IpSocketAddress]
        val client = tcp.client(connections = 1)(using io) // so that the second has the first's buffers
        def byte(i: Int): Byte = (i / 65536 * 7 + i).toByte
        val message = Array.tabulate[Byte](12 << 20)(byte)
        val taking = Future.Promise[Unit]()
        val peer = Future {
          Scope {
            val first = listener.accept()
            while first.readOrNull() != null do ()
          }
          Scope {
            val second = listener.accept()
            taking.asFuture.await
            var size = 0
            var wrong = -1
            var chunk = second.readOrNull()
            while chunk != null do {
              for b <- chunk do {
                if wrong < 0 && b != byte(size) then wrong = size
                size += 1
              }
              chunk = second.readOrNull()
            }
            (size, wrong)
          }
        }
        val kept = Scope(client.connect(address)) // past its scope, as code whose captures are not checked can
        val writing = Future(Scope {
          val second = client.connect(address)
          second.write(gears.async.streams.ByteChunk.wrap(message))
          second.endOfOutput()
        })
        io.sleep(300) // it waits for its peer, with some of the message in its buffer
        val read = scala.util.Try(kept.readOrNull())
        val written = scala.util.Try(kept.write(gears.async.streams.ByteChunk.wrap(new Array[Byte](60000))))
        taking.complete(Success(()))
        assert(read.failed.toOption.exists(_.isInstanceOf[IOException]), read.toString)
        assert(written.failed.toOption.exists(_.isInstanceOf[IOException]), written.toString)
        writing.await
        val heard = peer.await
        assertEquals(heard, (message.length, -1), "how much came, and where it was first wrong")
      }
    }
  }

  test("a connection that is being read as its scope ends is closed as any other, and the read ends") {
    running { io ?=>
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))(using io)
        val address = listener.address.asInstanceOf[IpSocketAddress]
        val peer = Future(Scope {
          val connection = listener.accept()
          val end = connection.readOrNull() // waits for the end that closing tells it of
          connection.write(gears.async.streams.ByteChunk.wrap("bye".getBytes(StandardCharsets.UTF_8)))
          end == null
        })
        var reading: Future[Chunk[Byte] | Null] | Null = null
        val outcome = scala.util.Try(Scope {
          val connection = tcp.connect(address)(using io)
          reading = Future(connection.readOrNull())
          io.sleep(100)
          "ended"
        })
        assertEquals(outcome, Success("ended"))
        val ended = settled(io, peer)
        assertEquals(ended, Success(true))
        settled(io, reading.nn) match {
          case Success(_) | Failure(_: IOException) => ()
          case other                                => fail(s"the read: $other")
        }
      }
    }
  }

  /** `io`, which does `before` ahead of each op it performs, with the op: what comes as an op is about to begin. */
  private def meddled(io: Io[backend.Interface])(before: () => Unit): Io[backend.Interface] { val ops: io.ops.type } =
    new Io[backend.Interface] {
      val backend: io.backend.type = io.backend
      val ops: io.ops.type = io.ops
      private[io] def performWithin(op: Op, timeoutMillis: Long)(using Async): Unit = {
        before()
        io.performWithin(op, timeoutMillis)
      }
    }

  test("a server told to listen no more by one who is cancelled as the listener is closed is closed all the same") {
    running { io ?=>
      var stopping: Future[Unit] | Null = null
      var cancelled = false
      // Cancels whoever tells the server to stop, as the one op that takes, the listener's close, is to begin.
      val meddling = meddled(io) { () =>
        val whose = stopping
        if whose != null then {
          stopping = null
          cancelled = true
          whose.cancel()
        }
      }
      val address = Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))(using meddling)
        val go = Future.Promise[Unit]()
        val unlistening = Future {
          go.asFuture.await
          listener.unlisten()
        }
        stopping = unlistening
        go.complete(Success(()))
        unlistening.awaitResult
        listener.address.asInstanceOf[IpSocketAddress]
      }
      assert(cancelled, "nobody was cancelled: the close was not performed")
      val reached = scala.util.Try(Scope {
        tcp.connect(address)(using io)
        ()
      })
      assert(reached.isFailure, "the listener is open, though its scope has ended")
    }
  }

  test("a server told to listen no more does so while an accept waits for a client, and the accept ends") {
    running { io ?=>
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))(using io)
        val address = listener.address.asInstanceOf[IpSocketAddress]
        // Two: one that has the turn to accept, and one that waits for it.
        val accepting = Seq.fill(2)(Future(Scope { listener.accept(); () }))
        io.sleep(100)
        val unlistening = Future(listener.unlisten())
        val told = settled(io, unlistening)
        assertEquals(told, Success(()))
        for accept <- accepting do {
          val outcome = settled(io, accept)
          assert(outcome.failed.toOption.exists(_.isInstanceOf[IOException]), outcome.toString)
        }
        val reached = scala.util.Try(Scope {
          tcp.connect(address)(using io)
          ()
        })
        assert(reached.isFailure, "the listener is open")
      }
    }
  }
}
